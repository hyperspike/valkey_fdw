-- behaviour that has to be the same on a single server and on a cluster

\getenv server_options VALKEY_SERVER_OPTIONS
create server srv foreign data wrapper valkey_fdw options (:server_options);
create user mapping for public server srv;

\! sh test/valkey_cli.sh clean

create foreign table kv (key text, val text) server srv options (database '15');
create foreign table sets (key text, val text[]) server srv
       options (database '15', tabletype 'set');
create foreign table ints (key text, val int) server srv options (database '15');

-- tables only show keys of their own type, however they are interleaved
insert into kv select 'kv' || i, i from generate_series(1, 3000) i;
insert into sets select 'set' || i, array[i::text] from generate_series(1, 3000) i;
select count(*), count(distinct key), sum(val::int) from kv;
select count(*), count(distinct key) from sets;

-- sizes cover the whole cluster
create function table_size(query text) returns text language plpgsql as $$
declare
  line text;
begin
  for line in execute 'explain ' || query loop
    if line like '%Table Size%' then return trim(line); end if;
  end loop;
end $$;
select table_size('select * from kv');

-- a scan can be repeated, including one that takes several batches
set enable_material = off;
set enable_hashjoin = off;
set enable_mergejoin = off;
set enable_memoize = off;
select n, (select count(*) from kv where val::int > n) from (values (0), (1000), (2999)) v(n);
select n, (select count(*) from kv where key = 'kv7' and val::int > n) from (values (0), (1), (9)) v(n);
select count(*) from (values (1), (2)) v(n) left join kv on val::int >= n;
reset all;

-- a statement must not see the keys it writes itself
update kv set key = 'new' || key;
select count(*), count(*) filter (where key ~ '^newkv[0-9]+$') as renamed_once from kv;
insert into kv select 'copy' || key, val from kv;
select count(*), count(*) filter (where key ~ '^copynewkv[0-9]+$') as copied_once from kv;

-- comparing with something other than text
select * from ints where val = 5 and key in ('newkv5', 'newkv6');

\! sh test/valkey_cli.sh clean

-- renaming keys: in a cluster these are mostly in different slots
insert into kv select 'kv' || i, i from generate_series(1, 20) i;
\! sh test/valkey_cli.sh expire kv1 1000
update kv set key = 'new' || key;
select * from kv order by val::int;
\! test $(sh test/valkey_cli.sh ttl newkv1) -gt 900 && echo expiry kept
\! sh test/valkey_cli.sh ttl newkv2
update kv set key = 'newkv2' where key = 'newkv1';
-- same slot
insert into kv values ('{tag}a', 'x');
update kv set key = '{tag}b' where key = '{tag}a';
select * from kv where key like '{tag}%';
insert into sets values ('s', '{a}');
update sets set key = 't', val = '{b}' where key = 's';
select * from sets;

-- singleton zset priority
create foreign table z (key text, priority numeric) server srv
       options (database '15', tabletype 'zset', singleton_key 'z');
insert into z values ('a', 1), ('b', 2);
update z set priority = 7 where key = 'a';
select * from z order by key;

insert into kv values (null, 'x');
insert into z values ('c', null);

-- authentication: this user may only touch keys starting with "auth:"
create server srv_auth foreign data wrapper valkey_fdw options (:server_options);
create user mapping for public server srv_auth options (username 'fdw', password 'secret');
create foreign table auth_kv (key text, val text) server srv_auth options (database '15');
insert into auth_kv select 'auth:' || i, i from generate_series(1, 10) i;
select * from auth_kv where key = 'auth:3';
do $$ begin
  insert into auth_kv values ('other', 'x');
exception when others then
  raise notice 'insert denied: %', sqlerrm ~ 'NOPERM';
end $$;
-- values we may not read are an error rather than missing rows
do $$ begin
  perform * from auth_kv;
exception when others then
  raise notice 'scan denied: %', sqlerrm ~ 'NOPERM';
end $$;
alter user mapping for public server srv_auth options (set password 'wrong');
do $$ begin
  perform * from auth_kv;
exception when others then
  raise notice 'login denied: %', sqlerrm ~ 'WRONGPASS';
end $$;

-- nor does giving up on a scan leave connections behind
create temp table c (line text);
create function clients() returns int language plpgsql as $$
declare n int;
begin
  copy c from program 'ls -l /proc/$PPID/fd | grep -c socket';
  delete from c returning line into n;
  return n;
end $$;
select clients() as before \gset
do $$ begin
  for i in 1..20 loop
    begin
      insert into kv values ('newkv2', 'dup');
    exception when unique_violation then null;
    end;
    perform * from kv limit 1;
  end loop;
end $$;
select :before > 0 as counted, clients() - :before as leaked;

\! sh test/valkey_cli.sh clean
