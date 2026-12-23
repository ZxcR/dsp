#!/bin/sh
# The version of the images: the commit, marked if the tree has changes that are
# not committed.
cd "$(dirname "$0")" || exit 1
rev=$(git rev-parse --short=12 HEAD 2>/dev/null) || { echo unknown; exit 0; }
[ -z "$(git status --porcelain)" ] || rev=$rev-dirty
echo "$rev"
