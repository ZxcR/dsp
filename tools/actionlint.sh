#!/bin/sh
# actionlint, pinned in tools/actionlint/go.mod, over the workflows of GitHub.
#   actionlint.sh [workflow files]     default: all of .github/workflows
# Without shellcheck and pyflakes: actionlint would use whatever the machine has
# and pass on one computer what fails on another.
set -eu
if [ $# -eq 0 ]; then
	set --
	for f in .github/workflows/*.yml .github/workflows/*.yaml; do
		[ ! -f "$f" ] || set -- "$@" "$f"
	done
	[ $# -gt 0 ] || { echo "no workflows in .github/workflows: nothing was checked" >&2; exit 1; }
fi
bin=$(go tool -modfile=tools/actionlint/go.mod -n actionlint)
"$bin" -shellcheck= -pyflakes= "$@"
