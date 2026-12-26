#!/bin/sh
# Writes a new file of secrets with random values, mode 0600. To an existing file
# only the names it does not have are added: its lines stay as they are, and a
# file open beyond its owner's reading and writing is narrowed to 0600. Nothing
# secret is printed.
#   env.sh <file>
set -eu
file=${1:?usage: env.sh <file>}
# A link to nowhere is not written through.
if [ -L "$file" ] && [ ! -e "$file" ]; then
	echo "$file is a link to nowhere, left unchanged"
	exit 0
fi
if [ -e "$file" ] && [ ! -f "$file" ]; then
	echo "$file is not a file" >&2
	exit 1
fi
umask 077
here=$(dirname "$0")

# n bytes from the random source of the kernel, in hex.
random() {
	hex=$(od -An -v -N"$1" -tx1 /dev/urandom | tr -d ' \n')
	[ "${#hex}" -eq $((2 * $1)) ] || { echo "cannot read /dev/urandom" >&2; exit 1; }
	printf '%s' "$hex"
}

names="POSTGRES_ADMIN_PASSWORD POSTGRES_CONTROL_PASSWORD POSTGRES_BILLING_PASSWORD POSTGRES_LAB_PASSWORD \
CLICKHOUSE_ANALYTICS_PASSWORD CLICKHOUSE_LAB_PASSWORD \
REDIS_BUDGETER_PASSWORD REDIS_LAB_PASSWORD \
GRAFANA_ADMIN_PASSWORD CONTROL_ADMIN_KEY DSP_TOKEN_KEYS"

# The line of a name with a new value.
line() {
	case $1 in
	# TZ 6.4: pairs "number:64 hex digits", the last one seals.
	DSP_TOKEN_KEYS) value=1:$(random 32) ;;
	*) value=$(random 24) ;;
	esac
	echo "$1=$value"
}

if [ -e "$file" ]; then
	[ -r "$file" ] || { echo "cannot read $file" >&2; exit 1; }
	block=""
	added=""
	for name in $names; do
		# The forms of a line that dc.sh and Compose take for this name.
		if grep -q "^[[:space:]]*\(export[[:space:]]\{1,\}\)\{0,1\}${name}[[:space:]]*[=:]" "$file"; then
			# An empty key stays, and is told: whoever asks for it says "run make env".
			if [ "$name" = CONTROL_ADMIN_KEY ] && value=$(sh "$here/env-value.sh" "$file" "$name") && [ -z "$value" ]; then
				echo "$file: $name is there but its value is empty: delete that line and run make env again"
			fi
			continue
		fi
		new=$(line "$name")
		block="$block$new
"
		added="$added $name"
	done
	if [ -z "$added" ]; then
		echo "$file has every name, left unchanged"
		exit 0
	fi
	# A last line without its end would get the first new one.
	[ -z "$(tail -c 1 "$file")" ] || block="
$block"
	if [ -n "$(find -L "$file" -prune -perm /0177)" ]; then
		chmod 600 "$file"
		echo "$file: mode narrowed to 0600"
	fi
	printf '%s' "$block" >>"$file"
	echo "$file: added$added"
	exit 0
fi

tmp=$(mktemp "$file.XXXXXX")
trap 'rm -f "$tmp"' EXIT
{
	echo "# Made by make env. Never commit this file."
	for name in $names; do
		line "$name"
	done
} >"$tmp"

# ln does not replace a file that appeared meanwhile.
ln "$tmp" "$file"
echo "$file created"
