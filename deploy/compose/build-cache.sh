#!/bin/sh
# Cache of Docker layers between runs of CI, without actions of third parties: a
# builder of the driver docker-container, filled from a folder and saved to it
# (actions/cache keeps the folder). It holds the layers of the stage "deps" of
# the Dockerfile: the Go image and the modules. Later builds use the builder
# through BUILDX_BUILDER, which compose reads too.
#   build-cache.sh <folder>
set -eu
dir=${1:?usage: build-cache.sh <folder>}
builder=${BUILDX_BUILDER:?set BUILDX_BUILDER to the name of the builder}
root=$(cd "$(dirname "$0")/../.." && pwd)
image=moby/buildkit:v0.35.2@sha256:806a47f64ca083ba5729962932a9a5221cce2caf09948e20e671161835091f0c

docker buildx inspect "$builder" >/dev/null 2>&1 ||
	docker buildx create --name "$builder" --driver docker-container --driver-opt "image=$image" >/dev/null

set --
[ ! -f "$dir/index.json" ] || set -- --cache-from "type=local,src=$dir"
docker buildx build --builder "$builder" --target deps "$@" --cache-to "type=local,dest=$dir,mode=max" "$root"
