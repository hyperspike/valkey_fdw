#!/bin/sh
# Prepare database 15 for the regression tests.
#
#	valkey_cli.sh load		run the commands in test/valkey_setup
#	valkey_cli.sh clean		empty the database, on every node of a cluster
#	valkey_cli.sh <command>		run a single command
#
# VALKEY_PORTS lists the local ports to clean, the first being the one to send
# other commands to.  VALKEY_CLI_OPTIONS holds extra arguments, e.g. for TLS.
set -eu

ports=${VALKEY_PORTS:-6379}

cli() {
	port=$1
	shift
	# -c follows cluster redirects, and is harmless otherwise
	valkey-cli ${VALKEY_CLI_OPTIONS:-} -e -c -p "$port" -n 15 "$@" </dev/null
}

case $1 in
	load)
		while read -r line; do
			# shellcheck disable=SC2086 # split into arguments
			cli "${ports%% *}" $line >/dev/null
		done <"$(dirname "$0")/valkey_setup"
		;;
	clean)
		for port in $ports; do
			cli "$port" flushdb >/dev/null
		done
		;;
	*)
		cli "${ports%% *}" "$@"
		;;
esac
