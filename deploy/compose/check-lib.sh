# The check function of check-storage.sh and check-access.sh, to be sourced.
# Every refusal is matched against its reason, and stands next to a successful
# call of the same kind.
failed=0

# check <name> <pattern the output must contain> <command...>
check() {
	name=$1
	want=$2
	shift 2
	got=$("$@" 2>&1) || true
	if printf '%s' "$got" | grep -q "$want"; then
		echo "ok   $name"
	else
		echo "FAIL $name: $got"
		failed=1
	fi
}


# same <name> <file with the expected lines> <command...>
# The whole output must be the file: a right too many fails like a missing one.
# The commands print names and rights, never a password or its hash.
same() {
	name=$1
	want=$2
	shift 2
	status=0
	got=$("$@" 2>&1) || status=$?
	if [ "$status" = 0 ] && difference=$(printf '%s\n' "$got" | diff "$want" -); then
		echo "ok   $name"
		return
	fi
	if [ "$status" != 0 ]; then
		echo "FAIL $name: could not list: $got"
	else
		printf '%s\n' "$difference" | sed -n -e "s/^> /FAIL $name: not expected: /p" -e "s/^< /FAIL $name: missing: /p"
	fi
	failed=1
}
