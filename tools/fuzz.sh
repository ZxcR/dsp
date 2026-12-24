#!/bin/sh
# 60 seconds of FuzzOpenToken (TZ 10). A failing input, which go test writes
# into the repository, is moved out of it and its path is printed.
set -eu
pkg=platform/token
corpus=$pkg/testdata/fuzz
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
list() { [ ! -d "$corpus" ] || find "$corpus" -type f | sort; }
list >"$work/before"
had_testdata=1
[ -d "$pkg/testdata" ] || had_testdata=0

status=0
go test -run '^$' -fuzz '^FuzzOpenToken$' -fuzztime 60s "./$pkg" >"$work/log" 2>&1 || status=$?
cat "$work/log"

list >"$work/after"
new=$(comm -13 "$work/before" "$work/after")
if [ -n "$new" ]; then
	kept=$(mktemp -d "${TMPDIR:-/tmp}/dsp-fuzz.XXXXXX")
	echo "$new" | while IFS= read -r f; do mv "$f" "$kept/"; done
	echo "failing input moved to $kept (put it under $corpus/FuzzOpenToken/ to repeat)" >&2
	[ "$had_testdata" = 1 ] || find "$pkg/testdata" -depth -type d -empty -delete
	status=1
fi
# Without a matching fuzz test go test only warns and succeeds.
if [ "$status" = 0 ] && ! grep -q '^fuzz: elapsed' "$work/log"; then
	echo "FuzzOpenToken did not run" >&2
	status=1
fi
exit "$status"
