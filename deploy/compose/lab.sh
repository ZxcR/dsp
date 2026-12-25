#!/bin/sh
# "make run" and "make ab" (TZ 9.3): "lab run" and "lab ab" on the computer,
# against the stand that runs. No image is built: the stand must already run the
# tree as it is.
#   lab.sh run|ab
#   S                the scenario
#   RPS DURATION SEED, SET="key=value ..."
#   PAIRS, VARIANT="key=value ..."   of ab
#   ALLOW_UNPINNED=1 where bidder and lab have no cores of their own, check the
#                    answers and only print the latency
#   LAB_PORT, BIDDER_ADMIN_PORT      the ports, if "make up" was given others
#   SNAPSHOT_WAIT    seconds the bidder may take to load the snapshot, 20
set -eu
here=$(dirname "$0")
root=$(cd "$here/../.." && pwd)
cd "$root"
here=deploy/compose
command=${1:?usage: lab.sh run or ab}
stop() {
	echo "$*" >&2
	exit 1
}
[ -n "${S:-}" ] || stop "make $command S=<scenario of configs/scenarios.yaml>"

# The addresses lab run calls: those of the published ports.
[ -z "${LAB_PORT:-}" ] || export DSP_LAB_EXCHANGE_URL="${DSP_LAB_EXCHANGE_URL:-http://127.0.0.1:$LAB_PORT}"
[ -z "${BIDDER_ADMIN_PORT:-}" ] ||
	export DSP_LAB_BIDDER_ADMIN_URL="${DSP_LAB_BIDDER_ADMIN_URL:-http://127.0.0.1:$BIDDER_ADMIN_PORT}"

version=${IMAGE_VERSION:-$("$here"/version.sh)}
for name in bidder lab; do
	id=$("$here"/dc.sh ps -q "$name") || stop "cannot ask Compose about $name"
	[ -n "$id" ] || stop "the stand is not up ($name does not run): make up, then make seed"
	image=$(docker inspect -f '{{.Config.Image}}' "$id")
	[ "$image" = "dsp-$name:$version" ] ||
		stop "$name runs $image, and the tree is $version: first make up, or make deploy SVC=$name"
done

url=${DSP_LAB_BIDDER_ADMIN_URL:-http://127.0.0.1:19091}
# The bidder looks for a new snapshot every few seconds: just after "make seed"
# it may not have it yet.
waited=0
while :; do
	metrics=$(curl -fsS --max-time 5 "$url/metrics") || stop "the bidder does not answer at $url/metrics: make up"
	printf '%s\n' "$metrics" | grep -qx 'bidder_snapshot_version 0' || break
	[ "$waited" -lt "${SNAPSHOT_WAIT:-20}" ] || stop "the bidder has no snapshot of campaigns: first make seed"
	waited=$((waited + 1))
	sleep 1
done

set -- "$command" "$S"
[ -z "${RPS:-}" ] || set -- "$@" --rps "$RPS"
[ -z "${DURATION:-}" ] || set -- "$@" --duration "$DURATION"
[ -z "${SEED:-}" ] || set -- "$@" --seed "$SEED"
# Words of SET and VARIANT, without the expansion of file names.
set -f
for item in ${SET:-}; do set -- "$@" --set "$item"; done
if [ "$command" = ab ]; then
	[ -z "${PAIRS:-}" ] || set -- "$@" --pairs "$PAIRS"
	for item in ${VARIANT:-}; do set -- "$@" --variant "$item"; done
fi
set +f
[ "${ALLOW_UNPINNED:-}" != 1 ] || set -- "$@" --allow-unpinned

# The program of the computer, not an image. "exec": Ctrl-C reaches it, and it
# stops the load and brings the services back; its exit code is that of make.
go build -o bin/lab ./lab
exec bin/lab "$@"
