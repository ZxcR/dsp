#!/bin/sh
# Compares the contracts with main and origin/main; while neither has them, with
# the first commit that added them. On main itself that would compare the branch
# with itself, so there the previous state of the branch is compared too:
#   BUF_BREAKING_BEFORE  set by CI to the commit that main was at before the push
#                        (github.event.before), all zeros for a new branch;
#   without it           every parent of HEAD.
# Missing history is an error: nothing passes without having been compared.
set -eu
dir=api/proto
fail() { echo "buf breaking: $*" >&2; exit 1; }

git_dir=$(git rev-parse --git-common-dir) || fail "not a git repository: the history of the contracts is needed"

has_contracts() { git cat-file -e "$1:$dir" 2>/dev/null; }
shallow() {
	answer=$(git rev-parse --is-shallow-repository) || fail "cannot tell whether the clone is shallow"
	[ "$answer" != false ]
}
# Puts the first commit that added the contracts into $first.
first_commit() {
	! shallow ||
		fail "$1 and the clone is shallow, the first commit of the contracts cannot be found: run git fetch --unshallow"
	added=$(git log --reverse --diff-filter=A --format=%H HEAD -- "$dir")
	first=$(echo "$added" | head -n 1)
	[ -n "$first" ] || fail "no commit has added $dir"
}

refs=""
for ref in refs/heads/main refs/remotes/origin/main; do
	! has_contracts "$ref" || refs="$refs $ref"
done
if [ -z "$refs" ]; then
	first_commit "main has no $dir"
	refs=$first
fi

branch=$(git symbolic-ref -q HEAD) || branch=""
if [ "$branch" = refs/heads/main ] || [ "${GITHUB_REF:-}" = refs/heads/main ]; then
	before=${BUF_BREAKING_BEFORE:-}
	case $before in
	"")
		parents=$(git rev-parse 'HEAD^@') || fail "cannot read the parents of HEAD"
		if [ -z "$parents" ]; then
			! shallow || fail "on main and the clone is shallow, the previous commit is missing: run git fetch --unshallow"
			fail "on main and HEAD has no parent: there is no previous state to compare with"
		fi
		previous=""
		for parent in $parents; do
			git cat-file -e "$parent^{commit}" 2>/dev/null || fail "the parent $parent of HEAD is not in the clone"
			! has_contracts "$parent" || previous="$previous $parent"
		done
		;;
	*[!0-9a-f]*) fail "BUF_BREAKING_BEFORE is not a commit hash: '$before'" ;;
	*[!0]*)
		git cat-file -e "$before^{commit}" 2>/dev/null ||
			fail "the previous state $before of main is not in the clone (force push or shallow clone): nothing was compared with it"
		previous=""
		! has_contracts "$before" || previous=$before
		;;
	*)
		echo "buf breaking: main is a new branch, it has no previous state"
		previous=""
		;;
	esac
	# A previous state without contracts cannot show what was deleted.
	if [ -z "$previous" ]; then
		first_commit "the previous state of main has no $dir"
		previous=$first
	fi
	refs="$refs $previous"
fi

for ref in $refs; do
	echo "buf breaking: against $ref"
	go tool -modfile=tools/go.mod buf breaking --against "$git_dir#ref=$ref"
done
