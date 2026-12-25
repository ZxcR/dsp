#!/bin/sh
# docker compose for this project, with the memory set, the sets of cores and
# the file of secrets.
#   LIMITS   8gb (default) or 12gb
#   ENV_FILE secrets made by "make env", default .env; a relative path counts
#            from the current folder. A variable of the shell with a name from
#            this file does not replace its value.
#   DC_PROJECT  dsp-lab (default) or dsp-lab-check, the project of the checks
#   OBS      0: the programs send no profiles (there is no Pyroscope)
# Containers are pinned to cores only if Docker has at least 8 of them
# (cpus-pinned.env; with 12 or more cpus-wide.env, where lab gets more),
# otherwise not at all (cpus-free.env), which "up" and "run" say on stderr.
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
ncpu=$(docker info --format '{{.NCPU}}') || ncpu=""
case $ncpu in
# Without a daemon the CLI prints 0 and succeeds.
'' | 0 | *[!0-9]*) echo "cannot ask Docker for its number of cores, got '$ncpu'" >&2; exit 1 ;;
esac
cpus=$here/cpus-pinned.env
[ "$ncpu" -lt 12 ] || cpus=$here/cpus-wide.env
if [ "$ncpu" -lt 8 ]; then
	cpus=$here/cpus-free.env
	# Only where containers start: callers compare the whole output of "exec".
	value=""
	for arg in "$@"; do
		if [ -n "$value" ]; then
			value=""
			continue
		fi
		case $arg in
		--profile) value=1 ;;
		-*) ;;
		up | run)
			echo "containers are not pinned to cores (Docker has $ncpu, fewer than 8): measurements here do not count" >&2
			break
			;;
		*) break ;;
		esac
	done
fi
# Compose prefers the shell to the env files.
for name in $(sed -n 's/^[[:space:]]*\(export[[:space:]]\{1,\}\)\{0,1\}\([A-Za-z_][A-Za-z0-9_]*\)[[:space:]]*=.*/\2/p' "$cpus" "$ENV_FILE"); do
	case $name in
	ENV_FILE | LIMITS | PATH | HOME) ;;
	*) unset "$name" ;;
	esac
done
PYROSCOPE_URL=""
[ "${OBS:-1}" = 0 ] || PYROSCOPE_URL=http://pyroscope:4040
export PYROSCOPE_URL
project=${DC_PROJECT:-dsp-lab}
case $project in
dsp-lab | dsp-lab-check) ;;
*) echo "DC_PROJECT must be dsp-lab or dsp-lab-check, got '$project'" >&2; exit 1 ;;
esac
IMAGE_VERSION=${IMAGE_VERSION:-$("$here"/version.sh)}
export IMAGE_VERSION

exec docker compose -p "$project" --project-directory "$here" \
	--env-file "$here/limits-$LIMITS.env" --env-file "$cpus" --env-file "$ENV_FILE" -f "$here/compose.yaml" "$@"
