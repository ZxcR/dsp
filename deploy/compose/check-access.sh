#!/bin/sh
# Checks on the running full system that each account and container can do what
# TZ 3.2 and 3.3 give it and nothing else: the storages (check-storage.sh), then
# the networks and the file folders. Run it after "make up" and "make migrate";
# it can be run again.
set -eu
here=$(dirname "$0")
dc() { "$here"/dc.sh "$@"; }
. "$here"/check-lib.sh

"$here"/check-storage.sh || failed=1

# --- Networks: who can reach what.
id_of() { dc --profile tools ps -aq "$1"; }
for pair in \
	"bidder:aerospike app kafka pyroscope" "tracker:app kafka" "budgeter:app kafka redis" "profiler:aerospike app kafka" \
	"analytics:app clickhouse kafka" "control:app kafka postgres" "billing:app kafka postgres" "trainer:app" \
	"lab:aerospike app clickhouse postgres pyroscope redis"; do
	service=${pair%%:*}
	got=$(docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}} {{end}}' "$(id_of "$service")" |
		tr ' ' '\n' | sed -n 's/^dsp-lab_//p' | sort | tr '\n' ' ')
	check "networks: $service" "^${pair#*:} \$" echo "$got"
done
tool=$(dc config --images redis)
reach() { # service host port
	docker run --rm --network "container:$(id_of "$1")" --memory 32m --entrypoint sh "$tool" \
		-c "nc -z -w 3 $2 $3 && echo reached || echo refused"
}
check "network: control reaches postgres" '^reached$' reach control postgres 5432
check "network: tracker does not reach postgres" '^refused$' reach tracker postgres 5432
check "network: budgeter reaches redis" '^reached$' reach budgeter redis 6379
check "network: bidder does not reach redis" '^refused$' reach bidder redis 6379
check "network: analytics reaches clickhouse" '^reached$' reach analytics clickhouse 9000
check "network: control does not reach clickhouse" '^refused$' reach control clickhouse 9000
check "network: profiler reaches aerospike" '^reached$' reach profiler aerospike 3000
check "network: tracker does not reach aerospike" '^refused$' reach tracker aerospike 3000
check "network: trainer does not reach kafka" '^refused$' reach trainer kafka 9092

# --- Ports on the computer: only the addresses that lab on the computer calls,
# only on 127.0.0.1. No other container publishes a port, except Grafana, on
# 127.0.0.1 too. The port of the exchanges of bidder, 8080, is not among them,
# and the gRPC of control has no keys.
published() {
	got=$(docker port "$(id_of "$1")") || return 1
	[ -n "$got" ] || { echo none; return; }
	printf '%s\n' "$got" | LC_ALL=C sort | sed 's/:[0-9]*$//' | tr '\n' ' '
}
local_port() { printf '%s/tcp -> 127\\.0\\.0\\.1 ' "$1"; }
check "ports: bidder" "^$(local_port 9090)\$" published bidder
check "ports: lab" "^$(local_port 9090)\$" published lab
check "ports: control" "^$(local_port 8080)$(local_port 8081)$(local_port 9090)\$" published control
for service in $(dc --profile obs --profile tools ps --services); do
	case $service in
	bidder | lab | control) ;;
	grafana) check "ports: grafana" "^$(local_port 3000)\$" published grafana ;;
	*) check "ports: $service publishes none" '^none$' published "$service" ;;
	esac
done

# --- Time zones of the clients (TZ 5) come with the image.
check "time zones: bidder" '^found$' sh -c \
	"docker cp '$(id_of bidder):/usr/share/zoneinfo/Europe/Moscow' - >/dev/null && echo found"

# --- File folders: the images have no shell, so another container takes the
# mounts and the user of the service.
as() { # service shell-command
	docker run --rm --volumes-from "$(id_of "$1")" --user 65532:65532 --network none --memory 32m \
		--entrypoint sh "$tool" -c "$2"
}
# Every folder has one writer (TZ 3.3): no other container of the project has it
# open for writing, and the readers of the folder cannot write.
writers() { # volume
	for id in $(docker ps -aq --filter label=com.docker.compose.project=dsp-lab); do
		docker inspect -f '{{$s := index .Config.Labels "com.docker.compose.service"}}{{range .Mounts}}{{if .RW}}{{$s}} {{.Name}}{{println}}{{end}}{{end}}' "$id"
	done | sed -n "s/^\([^ ]*\) dsp-lab_$1\$/\1/p" | LC_ALL=C sort -u | tr '\n' ' '
}
for folder in "snapshots control bidder tracker lab" "uploads/segments control profiler" \
	"raw/events analytics billing" "training analytics trainer" "models trainer bidder"; do
	# shellcheck disable=SC2086
	set -- $folder
	volume=$(echo "$1" | tr / -)
	file=/var/lib/dsp/$1/access-check
	writer=$2
	shift 2
	check "files: only $writer has ${file%/*} for writing" "^$writer \$" writers "$volume"
	check "files: $writer writes it" '^written$' as "$writer" "echo written >$file && cat $file"
	for reader in "$@"; do
		check "files: $reader reads it" '^written$' as "$reader" "cat $file"
		check "files: $reader cannot write it" 'Read-only file system' as "$reader" "echo x >>$file"
	done
	as "$writer" "rm $file" || failed=1
done

[ "$failed" = 0 ] && echo "all access checks passed" || echo "some access checks failed"
exit $failed
