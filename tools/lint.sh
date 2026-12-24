#!/bin/sh
# golangci-lint, pinned in tools/lint/go.mod, with .golangci.yml.
#   lint.sh [flags of golangci-lint run]
# Without SVC the module of tools/repocheck is linted too.
set -eu
pkgs=$(sh tools/scope.sh)
bin=$(go tool -modfile=tools/lint/go.mod -n golangci-lint)
# Directories, which golangci-lint takes; scope.sh gives import paths.
# shellcheck disable=SC2086
[ -z "${SVC:-}" ] || pkgs=$(go list -f '{{.Dir}}' $pkgs)
# shellcheck disable=SC2086
"$bin" run "$@" $pkgs
if [ -z "${SVC:-}" ]; then
	cd tools/repocheck
	"$bin" run -c ../../.golangci.yml "$@" ./...
fi
