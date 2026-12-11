#!/bin/bash
# Run the regression tests against a single server and a cluster, each with
# and without TLS.  Needs the extension installed, and valkey-server and
# openssl in the PATH.  Usually run through "docker build --target test".
set -euo pipefail

cd "$(dirname "$0")/.."

work=$(mktemp -d)
status=0

cleanup() {
	pg_ctl -D "$work/pg" -m immediate stop >/dev/null 2>&1 || true
	local pids
	pids=$(cat "$work"/*/valkey.pid 2>/dev/null) || true
	if [ -n "$pids" ]; then
		kill $pids 2>/dev/null || true
		# they still write to their directories while shutting down
		for _ in $(seq 50); do
			kill -0 $pids 2>/dev/null || break
			sleep 0.1
		done
	fi
	# failing to tidy up says nothing about the tests
	rm -rf "$work" || true
}
trap cleanup EXIT

# certificates
(
	cd "$work"
	openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=Test CA" \
		-keyout ca.key -out ca.crt
	openssl req -newkey rsa:2048 -nodes -subj "/CN=valkey" \
		-keyout tls.key -out tls.csr
	printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' >san
	openssl x509 -req -in tls.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
		-days 2 -extfile san -out tls.crt
) >/dev/null 2>&1

tls_cli="--tls --cacert $work/ca.crt --cert $work/tls.crt --key $work/tls.key"

# start_valkey <port> <plain|tls> [server arguments]
start_valkey() {
	local port=$1 mode=$2
	shift 2
	mkdir "$work/$port"
	if [ "$mode" = tls ]; then
		set -- --port 0 --tls-port "$port" --tls-ca-cert-file "$work/ca.crt" \
			--tls-cert-file "$work/tls.crt" --tls-key-file "$work/tls.key" "$@"
	else
		set -- --port "$port" "$@"
	fi
	valkey-server --dir "$work/$port" --pidfile "$work/$port/valkey.pid" \
		--logfile "$work/$port/log" --daemonize yes --save "" \
		--user fdw on '>secret' '~auth:*' +@all "$@" >/dev/null
	local args=
	[ "$mode" = tls ] && args=$tls_cli
	for _ in $(seq 50); do
		valkey-cli $args -p "$port" ping >/dev/null 2>&1 && return
		sleep 0.1
	done
	cat "$work/$port/log"
	return 1
}

# start_cluster <first port> <plain|tls>
start_cluster() {
	local first=$1 mode=$2 args= nodes= port
	[ "$mode" = tls ] && args=$tls_cli
	for port in $first $((first + 1)) $((first + 2)); do
		set -- --cluster-enabled yes --cluster-databases 16
		[ "$mode" = tls ] && set -- "$@" --tls-cluster yes
		start_valkey "$port" "$mode" "$@"
		nodes="$nodes 127.0.0.1:$port"
	done
	valkey-cli $args --cluster create $nodes --cluster-yes >/dev/null
	for port in $first $((first + 1)) $((first + 2)); do
		until valkey-cli $args -p "$port" cluster info | grep -q cluster_state:ok; do
			sleep 0.1
		done
	done
}

start_valkey 7100 plain
start_valkey 7200 tls
start_cluster 7300 plain
start_cluster 7400 tls

initdb -D "$work/pg" --locale=C -E UTF8 -A trust >/dev/null

# run <name> <ports> <options> <cli options> <tests>
run() {
	echo "=== $1"
	export VALKEY_PORTS=$2 VALKEY_SERVER_OPTIONS=$3 VALKEY_CLI_OPTIONS=$4
	# restarted so that backends inherit nothing from the previous run
	pg_ctl -D "$work/pg" -w -l "$work/pg.log" -o "-k $work -c listen_addresses=" start >/dev/null
	if ! PGHOST=$work make -s installcheck REGRESS="$5"; then
		cat test/regression.diffs || true
		status=1
	fi
	if grep -E 'PANIC|terminated by signal' "$work/pg.log"; then
		status=1
	fi
	pg_ctl -D "$work/pg" -w stop >/dev/null
}

export VALKEY_PLAIN_PORT=7100
tls_options="tls 'true', tls_ca_file '$work/ca.crt', tls_cert_file '$work/tls.crt', tls_key_file '$work/tls.key'"
tests="options valkey_fdw behaviour"

run "single server" "7100" "address '127.0.0.1', port '7100'" "" "$tests"
run "single server, TLS" "7200" "address '127.0.0.1', port '7200', $tls_options" "$tls_cli" "$tests tls"
run "cluster" "7300 7301 7302" "address '127.0.0.1', port '7300', cluster 'true'" "" "$tests"
run "cluster, TLS" "7400 7401 7402" "address '127.0.0.1', port '7400', cluster 'true', $tls_options" "$tls_cli" "$tests tls"

exit $status
