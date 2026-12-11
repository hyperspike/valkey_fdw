Valkey FDW for PostgreSQL
========================

This PostgreSQL extension implements a Foreign Data Wrapper (FDW) for
the Valkey key/value database: http://valkey.io/

This code was originally experimental, and largely intended as a pet project
for Dave Page to experiment with and learn about FDWs in PostgreSQL. It has now been
extended for production use by Andrew Dunstan and refactored to against Valkey by
Dan Molik.

By all means use it, but do so entirely at your own risk! You have been
warned!

Building
--------

PostgreSQL 17, 18 and 19 are supported, all from the same source.

To build the code, you need OpenSSL and the libvalkey C interface to Valkey
installed on your system. You can get libvalkey from
https://github.com/valkey-io/libvalkey. Version 0.3 or later is required, 0.5.0
is what we test with, and it must be built with TLS support:

    make USE_TLS=1 install

Once that's done, the extension can be built with:

    PATH=/usr/local/pgsql18/bin/:$PATH make USE_PGXS=1
    sudo PATH=/usr/local/pgsql18/bin/:$PATH make USE_PGXS=1 install

(assuming you have PostgreSQL 18 in /usr/local/pgsql18).

Alternatively, build an image based on the official PostgreSQL one:

    docker build --build-arg PG_MAJOR=18 -t postgres-valkey .

Releases are also published as images, for amd64 and arm64. Use the pg17, pg18 or
pg19 tag for the latest release, or one like 1.0.0-pg18 for a specific one:

    docker pull ghcr.io/hyperspike/valkey_fdw:pg18

Dave has tested the original on Mac OS X 10.6 only, and Andrew on Fedora and
Suse. Other *nix's should also work.
Neither of us have tested on Windows, but the code should be good on MinGW.

Limitations
-----------

- There's no such thing as a cursor in Valkey in the SQL sense,
  nor MVCC, which leaves us
  with no way to atomically query the database for the available keys
  and then fetch each value. So, we get a list of keys to begin with,
  and then fetch whatever records still exist as we build the tuples.

- We can only push down a single qual to Valkey, which must use the
  TEXTEQ operator, and must be on the 'key' column.

- There is no support for non-scalar datatypes in Valkey
  such as lists, for PostgreSQL 9.1. There is such support for later releases.

- Valkey has acquired cursors as of Release 2.8. This is used in all the
  mainline branches from REL9_2_STABLE on, for operations which would otherwise
  either scan the entire Valkey database in a single sweep, or scan a single,
  possible large, keyset in a single sweep. Valkey Releases prior to 2.8 are
  maintained on the REL9_x_STABLE_pre2.8 branches.

- Valkey cursors have some significant limitations. The Valkey docs say:

    A given element may be returned multiple times. It is up to the
    application to handle the case of duplicated elements, for example only
    using the returned elements in order to perform operations that are safe
    when re-applied multiple times.

  The FDW makes no attempt to detect this situation in plain queries. Users
  should be aware of the possibility. INSERT and UPDATE statements do remove
  duplicates, and list all the keys before making any changes, so that they
  don't process the keys they write themselves.

Usage
-----

The following parameters can be set on a Valkey foreign server:

address:	The address or hostname of the Valkey server. For a cluster, this
		can be a comma separated list of nodes to try, each optionally with
		its own port, as in 'node1:7000,node2:7000'.
	 	Default: 127.0.0.1

port:		The port number on which the Valkey server is listening.
     		Default: 6379

cluster:	Whether the server is part of a Valkey cluster. See below.
		Default: false

tls:		Whether to connect using TLS. The options below require it.
		Default: false

tls_verify:	How to check the server's certificate: 'full' requires it to be
		signed by a trusted CA and issued to the host we connect to, 'ca'
		only checks the CA, and 'none' checks nothing.
		Default: full

tls_server_name: The host name to expect in the certificate, and to ask the
		server for (SNI).
		Default: the address connected to

tls_ca_file:	File with the trusted CA certificates.
tls_ca_dir:	Directory with the trusted CA certificates, as prepared by
		"openssl rehash".
		Default: the system's CA certificates

tls_cert_file:	File with the client certificate, and any intermediate ones.
tls_key_file:	File with its private key, which can't have a passphrase.
		Default: no client certificate

The files are read by the PostgreSQL server, with the privileges of the user it
runs as, so only superusers may set those options.

The following parameters can be set on a Valkey foreign table:

database:	The numeric ID of the Valkey database to query.
	  	Default: 0

(9.2 and later) tabletype: can be 'hash', 'list', 'set' or 'zset'
	    Default: none, meaning only look at scalar values.

(9.2 and later) tablekeyprefix: only get items whose names start with the prefix
        Default: none

(9.2 and later) tablekeyset: fetch item names from the named set
        Default: none

(9.2 and later) singleton_key: get all the values in the table from a single
named object.
	    Default: none, meaning don't just use a single object.

You can only have one of tablekeyset and tablekeyprefix, and if you use
singleton_key you can't have either.

Structured items are returned as array text, or, if the value column is a
text array as an array of values. In the case of hash objects this array is
an array of key, value, key, value ...

Singleton key tables are returned as rows with a single column of text
in the case of lists sets and scalars, rows with key and value text columns
for hashes, and rows with a value text columns and an optional numeric score
column for zsets.

The following parameters can be set on a user mapping for a Valkey
foreign server:

username:	The ACL user to authenticate as. Requires a password.
     Default: none, meaning the default user

password:	The password to authenticate to the Valkey server with.
     Default: <none>

Clusters
--------

With the cluster option, commands are sent to whichever node holds the key, and
scans visit every primary. The nodes are discovered from those in the address
option, so they must be reachable from the PostgreSQL server at the addresses
they announce. Some things to be aware of:

- With TLS, every node's certificate is checked against the address that the
  node announces, which often is an IP address. If the certificates only contain
  host names, either have the nodes announce those (cluster-announce-hostname and
  cluster-preferred-endpoint-type) or set tls_server_name to a name that all the
  certificates share.

- Databases other than 0 need Valkey 9 or later, with cluster-databases set.

- Updating the key column usually moves the value to a different hash slot,
  which RENAME can't do. It is copied and then deleted instead, preserving its
  expiry. If that gets interrupted both keys may remain.

- If a node fails during a scan then the query fails, rather than returning only
  some of the rows. While slots are being migrated a scan may return keys twice.

Insert, Update and Delete
-------------------------

PostgreSQL acquired support for modifying foreign tables in release 9.3, and
now the Valkey Foreign Data Wrapper supports these too, for 9.3 and later
PostgreSQL releases. There are a few restriction on this:

- only INSERT works for singleton key list tables, due to limitations
  in the Valkey API for lists.
- INSERT and UPDATE only work for singleton key ZSET tables if they have the
  priority column
- non-singleton non-scalar tables must have an array type for the second column

Example
-------

	CREATE EXTENSION valkey_fdw;

	CREATE SERVER valkey_server
		FOREIGN DATA WRAPPER valkey_fdw
		OPTIONS (address '127.0.0.1', port '6379');

	CREATE FOREIGN TABLE valkey_db0 (key text, val text)
		SERVER valkey_server
		OPTIONS (database '0');

	CREATE USER MAPPING FOR PUBLIC
		SERVER valkey_server
		OPTIONS (password 'secret');

	CREATE FOREIGN TABLE myvalkeyhash (key text, val text[])
		SERVER valkey_server
		OPTIONS (database '0', tabletype 'hash', tablekeyprefix 'mytable:');

    INSERT INTO myvalkeyhash (key, val)
       VALUES ('mytable:r1','{prop1,val1,prop2,val2}');

    UPDATE myvalkeyhash
        SET val = '{prop3,val3,prop4,val4}'
        WHERE key = 'mytable:r1';

    DELETE from myvalkeyhash
        WHERE key = 'mytable:r1';

	CREATE FOREIGN TABLE myvalkey_s_hash (key text, val text)
		SERVER valkey_server
		OPTIONS (database '0', tabletype 'hash',  singleton_key 'mytable');

    INSERT INTO myvalkey_s_hash (key, val)
       VALUES ('prop1','val1'),('prop2','val2');

    UPDATE myvalkey_s_hash
        SET val = 'val23'
        WHERE key = 'prop1';

    DELETE from myvalkey_s_hash
        WHERE key = 'prop2';

A cluster using TLS and client certificates:

	CREATE SERVER valkey_cluster
		FOREIGN DATA WRAPPER valkey_fdw
		OPTIONS (address 'node1.example.com,node2.example.com',
		         cluster 'true',
		         tls 'true',
		         tls_ca_file '/etc/valkey/ca.crt',
		         tls_cert_file '/etc/valkey/client.crt',
		         tls_key_file '/etc/valkey/client.key');

	CREATE USER MAPPING FOR PUBLIC
		SERVER valkey_cluster
		OPTIONS (username 'postgres', password 'secret');

Testing
-------

The easiest way to run the tests is with Docker. This runs them against a single
server and a cluster, both with and without TLS:

    docker build --build-arg PG_MAJOR=18 --target test .

To do the same without Docker, install the extension and run test/run.sh, with
valkey-server, valkey-cli, openssl and the PostgreSQL programs in the PATH. It
starts all the servers it needs.


Authors
-------

Dave Page
dpage@pgadmin.org

Andrew Dunstan
andrew@dunslane.net

Dan Molik
dan@hyperspike.io
