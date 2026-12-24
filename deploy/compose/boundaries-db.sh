#!/bin/sh
# Rights in the storages (TZ 3.2), on a project of its own: it starts only the
# storages, applies the migrations of the services and of lab, checks and
# removes everything.
#   boundaries-db.sh [postgres] [clickhouse] [redis]     default: all three
set -eu
here=$(cd "$(dirname "$0")" && pwd)
[ $# -gt 0 ] || set -- postgres clickhouse redis
programs=""
for store in "$@"; do
	case $store in
	postgres) programs="$programs control billing" ;;
	clickhouse) programs="$programs analytics lab" ;;
	redis) ;;
	*) echo "unknown storage '$store'" >&2; exit 1 ;;
	esac
done
. "$here"/check-project.sh

# Images are built one at a time: parallel Go builds need too much memory.
for p in $programs; do
	dc build -q "$p"
done
dc up -d --wait --wait-timeout 180 "$@"
for p in $programs; do
	dc run --rm -T --no-deps "$p" migrate
done
"$here"/check-storage.sh "$@"
