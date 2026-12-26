#!/bin/sh
# "make seed", "make run" and "make ab" (TZ 9.3): "lab seed", "lab run" and
# "lab ab" on the computer, against the stand that runs. No image is built: for a
# run the stand must already run the tree as it is.
#   lab.sh seed|run|ab
#   S                the scenario
#   RPS DURATION SEED, SET="key=value ..."
#   PAIRS, VARIANT="key=value ..."   of ab
#   ALLOW_UNPINNED=1 where bidder and lab have no cores of their own, check the
#                    answers and only print the latency
#   LAB_PORT, BIDDER_ADMIN_PORT, CONTROL_API_PORT, CONTROL_GRPC_PORT,
#   CONTROL_ADMIN_PORT               the ports, if "make up" was given others
#   ENV_FILE         the secrets of "make up", default .env: the key of the
#                    administrator of control is read from it
#   SNAPSHOT_WAIT    seconds the bidder may take to load the snapshot, 20
set -eu
here=$(dirname "$0")
root=$(cd "$here/../.." && pwd)
cd "$root"
here=deploy/compose
command=${1:?usage: lab.sh seed, run or ab}
stop() {
	echo "$*" >&2
	exit 1
}
case $command in
seed) ;;
run | ab) [ -n "${S:-}" ] || stop "make $command S=<scenario of configs/scenarios.yaml>" ;;
*) stop "usage: lab.sh seed, run or ab" ;;
esac

# The addresses lab calls: those of the published ports.
[ -z "${LAB_PORT:-}" ] || export DSP_LAB_EXCHANGE_URL="${DSP_LAB_EXCHANGE_URL:-http://127.0.0.1:$LAB_PORT}"
[ -z "${BIDDER_ADMIN_PORT:-}" ] ||
	export DSP_LAB_BIDDER_ADMIN_URL="${DSP_LAB_BIDDER_ADMIN_URL:-http://127.0.0.1:$BIDDER_ADMIN_PORT}"
export DSP_LAB_CONTROL_GRPC="${DSP_LAB_CONTROL_GRPC:-127.0.0.1:${CONTROL_GRPC_PORT:-18081}}"
export DSP_LAB_CONTROL_URL="${DSP_LAB_CONTROL_URL:-http://127.0.0.1:${CONTROL_API_PORT:-18080}}"
export DSP_LAB_CONTROL_ADMIN_URL="${DSP_LAB_CONTROL_ADMIN_URL:-http://127.0.0.1:${CONTROL_ADMIN_PORT:-19092}}"

# The key reaches lab through its environment only: it is never printed and never
# an argument of a program. Set here, exported just before lab starts.
key=${DSP_LAB_CONTROL_KEY:-}
unset DSP_LAB_CONTROL_KEY
if [ -z "$key" ]; then
	file=${ENV_FILE:-.env}
	[ -f "$file" ] || stop "no file of secrets $file: run make env"
	# The last line of the name wins, as in Compose.
	key=$(sed -n 's/^[[:space:]]*\(export[[:space:]]\{1,\}\)\{0,1\}CONTROL_ADMIN_KEY[[:space:]]*=[[:space:]]*//p' "$file" |
		tail -n 1 | tr -d '\r' | sed -e 's/[[:space:]]*$//' -e 's/^"\(.*\)"$/\1/' -e "s/^'\(.*\)'\$/\1/")
	[ -n "$key" ] || stop "no CONTROL_ADMIN_KEY in $file: run make env"
fi

# Runs the program of the computer, not an image. "exec": Ctrl-C reaches it, and
# it stops the load and brings the services back; its exit code is that of make.
lab() {
	go build -o bin/lab ./lab
	export DSP_LAB_CONTROL_KEY="$key"
	exec bin/lab "$@"
}

if [ "$command" = seed ]; then
	id=$("$here"/dc.sh ps -q control) || stop "cannot ask Compose about control"
	[ -n "$id" ] || stop "the stand is not up (control does not run): make up"
	lab seed
fi

version=${IMAGE_VERSION:-$("$here"/version.sh)}
for name in bidder control lab; do
	id=$("$here"/dc.sh ps -q "$name") || stop "cannot ask Compose about $name"
	[ -n "$id" ] || stop "the stand is not up ($name does not run): make up, then make seed"
	image=$(docker inspect -f '{{.Config.Image}}' "$id")
	[ "$image" = "dsp-$name:$version" ] ||
		stop "$name runs $image, and the tree is $version: first make up, or make deploy SVC=$name"
done
case $version in
*-dirty)
	echo "WARNING: the tree has uncommitted changes, and the tag $version does not tell them apart:" >&2
	echo "WARNING: what was changed after make up or make deploy is not in the images that are measured" >&2
	;;
esac

# lab makes services anew with the LIMITS and OBS of this call, so they must be
# those the stand was started with. The settings and the environment of the
# containers hold secrets: they go to awk only.
config=$("$here"/dc.sh config) || stop "cannot ask Compose for the settings of the stand"
ids=$("$here"/dc.sh ps -q) || stop "cannot ask Compose for the containers of the stand"
format='@{{index .Config.Labels "com.docker.compose.service"}} {{.HostConfig.Memory}} {{.HostConfig.CpusetCpus}}{{range .Config.Env}}{{println}}{{.}}{{end}}'
# shellcheck disable=SC2086 # one word for each container
running=$(docker inspect -f "$format" $ids) || stop "cannot inspect the containers of the stand"
differs=$(printf '%s\n' "$running" | config=$config awk '
function value(line) {
	sub(/^[^:]*: */, "", line)
	gsub(/"/, "", line)
	return line
}
function compare(what, has, gets) {
	if (has != gets) printf "%s: %s is \"%s\", and this call gives \"%s\"\n", name, what, has, gets
}
BEGIN {
	n = split(ENVIRON["config"], lines, "\n")
	for (i = 1; i <= n; i++) {
		line = lines[i]
		if (line ~ /^[^ ]/) services = line == "services:"
		else if (!services) continue
		else if (line ~ /^  [^ ]+:$/) { name = substr(line, 3, length(line) - 3); memory[name] = 0 }
		else if (line ~ /^    mem_limit:/) memory[name] = value(line)
		else if (line ~ /^    cpuset:/) cpus[name] = value(line)
		else if (line ~ /^      DSP_OBS_PYROSCOPE_URL:/) url[name] = value(line)
	}
	name = ""
}
/^@/ {
	name = substr($1, 2)
	# Not in the config: the services of observability.
	if (name in memory) {
		compare("the memory limit in bytes", $2 + 0, memory[name] + 0)
		compare("the set of cores", $3 "", cpus[name] "")
		seen[name] = 1
	}
	next
}
/^DSP_OBS_PYROSCOPE_URL=/ { sub(/^[^=]*=/, ""); has[name] = $0 }
END {
	for (name in seen) compare("the address of Pyroscope", has[name] "", url[name] "")
}') || stop "cannot compare the settings of the stand"
[ -z "$differs" ] || stop "$differs
the stand was started with other settings: give make $command the LIMITS and OBS of make up, or make up anew with these"

url=${DSP_LAB_BIDDER_ADMIN_URL:-http://127.0.0.1:19091}
# The bidder bids once it has a snapshot, which may hold no campaigns at all: on
# a new stand control writes one before the seed. The campaigns then come by the
# topic and are in the index after the next build (docs/decisions/020), so just
# after "make seed" the bidder may not know them yet.
waited=0
while :; do
	metrics=$(curl -fsS --noproxy '*' --max-time 5 "$url/metrics") || stop "the bidder does not answer at $url/metrics: make up"
	missing=""
	if printf '%s\n' "$metrics" | grep -qx 'bidder_snapshot_version 0'; then
		missing="no snapshot"
	elif printf '%s\n' "$metrics" | grep -qx 'bidder_campaigns 0'; then
		missing="no campaigns"
	fi
	[ -n "$missing" ] || break
	[ "$waited" -lt "${SNAPSHOT_WAIT:-20}" ] || stop "the bidder has $missing: first make seed (make logs SVC=control)"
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

lab "$@"
