#!/bin/sh
# Writes a new file of secrets with random values, mode 0600. An existing file
# is left as it is. Nothing secret is printed.
#   env.sh <file>
set -eu
file=${1:?usage: env.sh <file>}
if [ -e "$file" ] || [ -L "$file" ]; then
	echo "$file exists, left unchanged"
	exit 0
fi
umask 077
tmp=$(mktemp "$file.XXXXXX")
trap 'rm -f "$tmp"' EXIT

# n bytes from the random source of the kernel, in hex.
random() {
	hex=$(od -An -v -N"$1" -tx1 /dev/urandom | tr -d ' \n')
	[ "${#hex}" -eq $((2 * $1)) ] || { echo "cannot read /dev/urandom" >&2; exit 1; }
	printf '%s' "$hex"
}

{
	echo "# Made by make env. Never commit this file."
	for name in \
		POSTGRES_ADMIN_PASSWORD POSTGRES_CONTROL_PASSWORD POSTGRES_BILLING_PASSWORD POSTGRES_LAB_PASSWORD \
		CLICKHOUSE_ANALYTICS_PASSWORD CLICKHOUSE_LAB_PASSWORD \
		REDIS_BUDGETER_PASSWORD REDIS_LAB_PASSWORD \
		GRAFANA_ADMIN_PASSWORD; do
		value=$(random 24)
		echo "$name=$value"
	done
	# TZ 6.4: pairs "number:64 hex digits", the last one seals.
	value=$(random 32)
	echo "DSP_TOKEN_KEYS=1:$value"
} >"$tmp"

# ln does not replace a file that appeared meanwhile.
ln "$tmp" "$file"
echo "$file created"
