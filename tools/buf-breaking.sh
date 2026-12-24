#!/bin/sh
# Compares the contracts with main and origin/main; while neither has them, with
# the first commit that added them. Missing history is an error.
set -eu
dir=api/proto
fail() { echo "buf breaking: $*" >&2; exit 1; }

git_dir=$(git rev-parse --git-common-dir) || fail "not a git repository: the history of the contracts is needed"
refs=""
for ref in refs/heads/main refs/remotes/origin/main; do
	! git cat-file -e "$ref:$dir" 2>/dev/null || refs="$refs $ref"
done
if [ -z "$refs" ]; then
	shallow=$(git rev-parse --is-shallow-repository)
	[ "$shallow" = false ] ||
		fail "main has no $dir and the clone is shallow, the first commit of the contracts cannot be found: run git fetch --unshallow"
	added=$(git log --reverse --diff-filter=A --format=%H HEAD -- "$dir")
	refs=$(echo "$added" | head -n 1)
	[ -n "$refs" ] || fail "no commit has added $dir"
fi
for ref in $refs; do
	echo "buf breaking: against $ref"
	go tool -modfile=tools/go.mod buf breaking --against "$git_dir#ref=$ref"
done
