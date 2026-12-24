#!/bin/sh
# govulncheck, pinned in tools/vuln/go.mod, over the packages of scope.sh. It
# needs the network for the database of vulnerabilities.
set -eu
pkgs=$(sh tools/scope.sh)
bin=$(go tool -modfile=tools/vuln/go.mod -n govulncheck)
status=0
# shellcheck disable=SC2086
"$bin" -test $pkgs || status=$?
case $status in
0) ;;
3) echo "govulncheck found vulnerabilities" >&2; exit 1 ;;
*) echo "govulncheck could not run (exit $status): is there a network? Nothing was checked." >&2; exit 1 ;;
esac
