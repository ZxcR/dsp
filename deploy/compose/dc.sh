#!/bin/sh
# docker compose for this project, with the memory set and the file of secrets.
#   LIMITS   8gb (default) or 12gb
#   ENV_FILE secrets made by "make env", default .env; a relative path counts
#            from the current folder
set -eu
here=$(dirname "$0")
LIMITS=${LIMITS:-8gb}
ENV_FILE=${ENV_FILE:-.env}

case $LIMITS in
8gb | 12gb) ;;
*) echo "LIMITS must be 8gb or 12gb, got '$LIMITS'" >&2; exit 1 ;;
esac
if [ ! -f "$ENV_FILE" ]; then
	echo "no file of secrets $ENV_FILE: run make env" >&2
	exit 1
fi
IMAGE_VERSION=${IMAGE_VERSION:-$("$here"/version.sh)}
export IMAGE_VERSION

exec docker compose --env-file "$here/limits-$LIMITS.env" --env-file "$ENV_FILE" -f "$here/compose.yaml" "$@"
