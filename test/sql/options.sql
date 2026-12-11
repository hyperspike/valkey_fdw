-- option validation, which needs no Valkey server

create server bad foreign data wrapper valkey_fdw options (port 'abc');
create server bad foreign data wrapper valkey_fdw options (port '65536');
create server bad foreign data wrapper valkey_fdw options (cluster 'maybe');
create server bad foreign data wrapper valkey_fdw options (address 'a,b');
create server bad foreign data wrapper valkey_fdw options (tls_verify 'ca');
create server bad foreign data wrapper valkey_fdw options (tls 'true', tls_verify 'maybe');
create server bad foreign data wrapper valkey_fdw options (tls 'true', tls_cert_file '/x');
create server bad foreign data wrapper valkey_fdw options (tls 'true', tls_key_file '/x');

create server good foreign data wrapper valkey_fdw
       options (address 'a, b:7000,[::1]:7001', port '6380', cluster 'on', tls 'on',
                tls_verify 'ca', tls_server_name 'valkey', tls_ca_file '/ca',
                tls_ca_dir '/cas', tls_cert_file '/cert', tls_key_file '/key');
-- can't leave the TLS options behind
alter server good options (set tls 'off');

create user mapping for public server good options (username 'u');
create user mapping for public server good options (username 'u', password 'p');

create foreign table bad (key text, val text) server good options (database '-1');

-- only one way of choosing keys
create foreign table bad (key text) server good options (singleton_key 'a', tablekeyprefix 'b');
create foreign table bad (key text) server good options (tablekeyprefix 'b', singleton_key 'a');
create foreign table bad (key text) server good options (singleton_key 'a', tablekeyset 'c');
create foreign table bad (key text) server good options (tablekeyset 'c', singleton_key 'a');

-- only superusers can make the server read files
create role regress_valkey_user;
grant usage on foreign data wrapper valkey_fdw to regress_valkey_user;
set role regress_valkey_user;
create server bad foreign data wrapper valkey_fdw options (tls 'true', tls_ca_file '/ca');
create server bad foreign data wrapper valkey_fdw
       options (tls 'true', tls_cert_file '/cert', tls_key_file '/key');
create server allowed foreign data wrapper valkey_fdw
       options (tls 'true', tls_server_name 'valkey');
reset role;

drop server good cascade;
drop server allowed;
revoke usage on foreign data wrapper valkey_fdw from regress_valkey_user;
drop role regress_valkey_user;
