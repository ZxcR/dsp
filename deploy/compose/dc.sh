#!/bin/sh
# docker compose for this project, with the memory set and the file of secrets.
#   LIMITS   8gb (default) or 12gb
#   ENV_FILE secrets made by "make env", default .env; a relative path counts
#            from the current folder. A variable of the shell with a name from
#            this file does not replace its value.
#   DC_PROJECT  dsp-lab (default) or dsp-lab-check, the project of the checks
#   DC_FILE     another compose file of the same folder (check-project.sh)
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
# Compose prefers the shell to the env files.
for name in $(sed -n 's/^[[:space:]]*\(export[[:space:]]\{1,\}\)\{0,1\}\([A-Za-z_][A-Za-z0-9_]*\)[[:space:]]*=.*/\2/p' "$ENV_FILE"); do
	case $name in
	ENV_FILE | LIMITS | PATH | HOME) ;;
	*) unset "$name" ;;
	esac
done
project=${DC_PROJECT:-dsp-lab}
case $project in
dsp-lab | dsp-lab-check) ;;
*) echo "DC_PROJECT must be dsp-lab or dsp-lab-check, got '$project'" >&2; exit 1 ;;
esac
IMAGE_VERSION=${IMAGE_VERSION:-$("$here"/version.sh)}
export IMAGE_VERSION

exec docker compose -p "$project" --project-directory "$here" \
	--env-file "$here/limits-$LIMITS.env" --env-file "$ENV_FILE" -f "${DC_FILE:-$here/compose.yaml}" "$@"
