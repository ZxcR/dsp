# One image for each of the nine programs, and for the kafkactl tool:
#   docker build --build-arg SERVICE=bidder -t dsp-bidder:<version> .
# Base images are pinned by digest. The builder matches the Go version of go.mod.

FROM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS deps
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

# A stage apart from deps, which CI caches (deploy/compose/build-cache.sh).
FROM deps AS build
COPY . .
# Declared here so that the layers above are the same for every image.
ARG SERVICE
ARG VERSION=
# The cache mount shares compiled dependencies between the images.
RUN --mount=type=cache,target=/root/.cache/go-build \
    case "$SERVICE" in \
      lab) pkg=./lab ;; \
      kafkactl) pkg=./platform/kafka/kafkactl ;; \
      bidder|tracker|budgeter|profiler|analytics|control|billing|trainer) pkg=./services/$SERVICE ;; \
      *) echo "SERVICE must be lab, kafkactl or a name from ./services, got '$SERVICE'" >&2; exit 1 ;; \
    esac && \
    CGO_ENABLED=0 go build -trimpath -ldflags "-X dsp-lab/platform/obs.Version=$VERSION -X dsp-lab/lab/internal/admin.Version=$VERSION" -o /out/app "$pkg"
# The folders of the file storage (TZ 3.3). A new named volume takes the owner
# of the folder it is mounted on, and the final image has no chown.
RUN mkdir -p /out/data/snapshots /out/data/uploads/segments /out/data/raw/events /out/data/training /out/data/models

# No shell and no package manager; runs as user 65532.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/app /app
COPY configs /etc/dsp/configs
COPY --from=build --chown=65532:65532 /out/data /var/lib/dsp
ENV DSP_CONFIG_DIR=/etc/dsp/configs
USER 65532:65532
ENTRYPOINT ["/app"]
