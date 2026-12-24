#!/bin/sh
# gofmt -l over the packages of scope.sh: a file that is not formatted, or that
# gofmt cannot read, fails.
set -eu
pkgs=$(sh tools/scope.sh)
if [ -z "${SVC:-}" ]; then
	out=$(gofmt -l .)
else
	# shellcheck disable=SC2086
	dirs=$(go list -f '{{.Dir}}' $pkgs)
	out=$(printf '%s\n' "$dirs" | while IFS= read -r d; do gofmt -l "$d"/*.go || exit 1; done)
fi
if [ -n "$out" ]; then
	echo "not formatted:" >&2
	echo "$out" >&2
	exit 1
fi
