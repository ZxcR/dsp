# One image for each of the nine programs:
#   docker build --build-arg SERVICE=bidder -t dsp-bidder:<version> .
# Base images are pinned by digest. The builder matches the Go version of go.mod.

FROM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build
ARG SERVICE
ARG VERSION=
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN case "$SERVICE" in \
      lab) pkg=./lab ;; \
      bidder|tracker|budgeter|profiler|analytics|control|billing|trainer) pkg=./services/$SERVICE ;; \
      *) echo "SERVICE must be lab or a name from ./services, got '$SERVICE'" >&2; exit 1 ;; \
    esac && \
    CGO_ENABLED=0 go build -trimpath -ldflags "-X dsp-lab/platform/obs.Version=$VERSION -X dsp-lab/lab/internal/admin.Version=$VERSION" -o /out/app "$pkg"

# No shell and no package manager; runs as user 65532.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/app /app
COPY configs /etc/dsp/configs
ENV DSP_CONFIG_DIR=/etc/dsp/configs
USER 65532:65532
ENTRYPOINT ["/app"]
