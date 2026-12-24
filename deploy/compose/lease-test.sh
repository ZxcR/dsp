#!/bin/sh
# reference/test_lease_model.py, unchanged, on a Redis of its own: the test
# empties its database. It runs in the network namespace of redis-lease, where
# localhost is that server and no other network exists.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
. "$here"/check-project.sh

image=dsp-lab-lease-test:local
docker build -q -t "$image" "$here/lease" >/dev/null
dc --profile lease up -d --wait --wait-timeout 60 redis-lease
redis=$(dc --profile lease ps -q redis-lease)
[ -n "$redis" ] || { echo "redis-lease is not running" >&2; exit 1; }
test_container=dsp-lab-test-lease-$$
# The exit code of the test is the exit code of this script.
docker run --rm --init --name "$test_container" --network "container:$redis" --memory 128m \
	--read-only --cap-drop ALL --user "$(id -u):$(id -g)" \
	-v "$root/reference:/repo/reference:ro" \
	-v "$root/services/budgeter/internal/lua:/repo/services/budgeter/internal/lua:ro" \
	"$image" python -B -u /repo/reference/test_lease_model.py 6379
