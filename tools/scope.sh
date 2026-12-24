#!/bin/sh
# Prints the packages to check: everything, or with SVC the program and what it
# depends on inside the repository, tests included.
set -eu
svc=${SVC:-}
if [ -z "$svc" ]; then
	echo ./...
	exit 0
fi
dir=""
if [ "$svc" = lab ]; then
	dir=lab
else
	for d in services/*/; do
		[ "$d" != "services/$svc/" ] || dir=services/$svc
	done
fi
if [ -z "$dir" ]; then
	names=$(ls services | tr '\n' ' ')
	echo "unknown SVC=$svc: want lab or one of: $names" >&2
	exit 1
fi
all=$(go list -deps -test -f '{{.ImportPath}}' "./$dir/...")
# "p [p.test]" and "p.test" are what the tests are built from. "p_test [p.test]"
# holds the tests of package p_test: go knows no package of that name.
printf '%s\n' "$all" | sed '/^\(.*\)_test \[\1\.test\]$/d; s/ \[.*//; /\.test$/d' | grep -E '^dsp-lab(/|$)' | sort -u
