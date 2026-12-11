-- certificate checks; the server demands a client certificate

\getenv server_options VALKEY_SERVER_OPTIONS
\getenv plain_port VALKEY_PLAIN_PORT
create server tls_srv foreign data wrapper valkey_fdw options (:server_options);
create user mapping for public server tls_srv;
create foreign table tls_kv (key text, val text) server tls_srv;

create function try() returns text language plpgsql as $$
begin
  perform * from tls_kv;
  return 'ok';
exception when others then
  return regexp_replace(sqlerrm, '^failed to connect to Valkey( cluster)?: ', '');
end $$;

select try();

-- certificate is from our CA, but for another host
alter server tls_srv options (add tls_server_name 'other.example');
select try();
alter server tls_srv options (add tls_verify 'ca');
select try();
alter server tls_srv options (drop tls_server_name, set tls_verify 'full');
select try();

-- names and addresses both work
alter server tls_srv options (set address 'localhost');
select try();

-- unknown CA
alter server tls_srv options (drop tls_ca_file);
select try();
alter server tls_srv options (set tls_verify 'none');
select try();

-- no client certificate
alter server tls_srv options (drop tls_cert_file, drop tls_key_file);
select try() <> 'ok' as refused;

-- the server does not speak TLS
alter server tls_srv options (set port :'plain_port');
select try() <> 'ok' as refused;
