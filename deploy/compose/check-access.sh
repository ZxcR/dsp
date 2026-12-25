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

# --- Ports on the computer: only the admin addresses of bidder and lab, and
# only on 127.0.0.1. The port of the exchanges, 8080, is not among them.
check "ports: bidder" '^9090/tcp -> 127\.0\.0\.1:[0-9]* $' echo "$(docker port "$(id_of bidder)" | tr '\n' ' ')"
check "ports: lab" '^9090/tcp -> 127\.0\.0\.1:[0-9]* $' echo "$(docker port "$(id_of lab)" | tr '\n' ' ')"

# --- Time zones of the clients (TZ 5) come with the image.
check "time zones: bidder" '^found$' sh -c \
	"docker cp '$(id_of bidder):/usr/share/zoneinfo/Europe/Moscow' - >/dev/null && echo found"

# --- File folders: the images have no shell, so another container takes the
# mounts and the user of the service.
as() { # service shell-command
	docker run --rm --volumes-from "$(id_of "$1")" --user 65532:65532 --network none --memory 32m \
		--entrypoint sh "$tool" -c "$2"
}
# Its image is that of the running lab: the tag of a tree that has changed since
# "make up" names no image.
lab_image=$(docker inspect -f '{{.Config.Image}}' "$(id_of lab)") || lab_image=""
case $lab_image in
dsp-lab:?*)
	if ! out=$(IMAGE_VERSION=${lab_image#dsp-lab:} "$here"/dc.sh --profile tools create lab-seed 2>&1); then
		echo "FAIL create lab-seed: $out"
		failed=1
	fi
	;;
*)
	echo "FAIL create lab-seed: the image of lab is '$lab_image', want dsp-lab:<version>"
	failed=1
	;;
esac
trap 'dc --profile tools rm -f lab-seed >/dev/null 2>&1 || true' EXIT
for folder in "snapshots lab-seed bidder tracker control lab" "uploads/segments control profiler" \
	"raw/events analytics billing" "training analytics trainer" "models trainer bidder"; do
	# shellcheck disable=SC2086
	set -- $folder
	file=/var/lib/dsp/$1/access-check
	writer=$2
	shift 2
	check "files: $writer writes ${file%/*}" '^written$' as "$writer" "echo written >$file && cat $file"
	for reader in "$@"; do
		check "files: $reader reads it" '^written$' as "$reader" "cat $file"
		check "files: $reader cannot write it" 'Read-only file system' as "$reader" "echo x >>$file"
	done
	as "$writer" "rm $file" || failed=1
done

[ "$failed" = 0 ] && echo "all access checks passed" || echo "some access checks failed"
exit $failed
