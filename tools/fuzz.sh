#!/bin/sh
# 60 seconds of each fuzz target, all at the same time (TZ 10). The arguments are
# "package:Target". A failing input, which go test writes into the repository,
# is moved out of it and its path is printed.
set -eu
[ $# -gt 0 ] || { echo "usage: fuzz.sh package:Target..." >&2; exit 2; }
# Several targets: one run of this script for each. They share the cores, so that
# their memory does not add up.
if [ $# -gt 1 ]; then
	FUZZ_PARALLEL=$(($(nproc) / $#))
	[ "$FUZZ_PARALLEL" -ge 1 ] || FUZZ_PARALLEL=1
	export FUZZ_PARALLEL
	pids=""
	for t; do
		sh "$0" "$t" &
		pids="$pids $!"
	done
	status=0
	for pid in $pids; do
		wait "$pid" || status=1
	done
	exit "$status"
fi
pkg=${1%:*}
target=${1#*:}
corpus=$pkg/testdata/fuzz
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
list() { [ ! -d "$corpus" ] || find "$corpus" -type f | sort; }
list >"$work/before"
had_testdata=1
[ -d "$pkg/testdata" ] || had_testdata=0

status=0
go test -run '^$' -fuzz "^$target\$" -fuzztime 60s ${FUZZ_PARALLEL:+-parallel "$FUZZ_PARALLEL"} "./$pkg" \
	>"$work/log" 2>&1 || status=$?
echo "== $pkg $target"
cat "$work/log"

list >"$work/after"
new=$(comm -13 "$work/before" "$work/after")
if [ -n "$new" ]; then
	kept=$(mktemp -d "${TMPDIR:-/tmp}/dsp-fuzz.XXXXXX")
	echo "$new" | while IFS= read -r f; do mv "$f" "$kept/"; done
	echo "failing input moved to $kept (put it under $corpus/$target/ to repeat)" >&2
	[ "$had_testdata" = 1 ] || find "$pkg/testdata" -depth -type d -empty -delete
	status=1
fi
# Without a matching fuzz test go test only warns and succeeds.
if [ "$status" = 0 ] && ! grep -q '^fuzz: elapsed' "$work/log"; then
	echo "$target did not run" >&2
	status=1
fi
exit "$status"
