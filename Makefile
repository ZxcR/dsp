# Commands of the project (TZ 9.3). Each recipe stops at the first error.
SHELL := /bin/sh
.SHELLFLAGS := -eu -c

.PHONY: env up down logs health gen migrate migrate-check access diag build-cache \
	boundaries check-fast check image deploy lease-test \
	bench seed run ab e2e kind-e2e cluster-up cluster-down \
	fmt vet lint lint-go lint-own lint-ci test-race test-tools fuzz vuln \
	boundaries-imports boundaries-buf-lint boundaries-buf-breaking boundaries-db

# Secrets of Compose; "make env" creates the file.
ENV_FILE ?= .env
# Memory set: 8gb or 12gb (deploy/compose/limits-*.env).
LIMITS ?= 8gb
# 0 leaves Prometheus, Grafana and Pyroscope out.
OBS ?= 1
# 1 makes "make down" delete the volumes, with all the data of the stand.
VOLUMES ?=
# 1 makes "make bench" write bench/baseline.txt instead of comparing with it.
SAVE ?=
# "make bench" fails on a change for the worse above this many percent.
BENCH_MAX_SLOWDOWN ?=
# Of "make run" and "make ab": the scenario, the load, the length of the
# measurement, the seed, "key=value ..." of --set; the pairs and
# "key=value ..." of --variant of ab; 1 to check answers only where bidder and lab
# have no cores of their own.
S ?=
RPS ?=
DURATION ?=
SEED ?=
SET ?=
PAIRS ?=
VARIANT ?=
ALLOW_UNPINNED ?=
# Folder of "make build-cache".
BUILD_CACHE ?=
# One program for check-fast, check, image, deploy and logs.
SVC ?=
export ENV_FILE LIMITS OBS SVC SAVE BENCH_MAX_SLOWDOWN
export S RPS DURATION SEED SET PAIRS VARIANT ALLOW_UNPINNED

DC = deploy/compose/dc.sh
OBS_PROFILE = $(if $(filter 0,$(OBS)),,--profile obs)
PROGRAMS = bidder tracker budgeter profiler analytics control billing trainer lab
IMAGES = $(PROGRAMS) kafkactl
# Images are built one at a time: parallel Go builds need too much memory.
BUILD = for s in $(1); do $(DC) --profile tools build $$s || exit 1; done
# The steps of check and boundaries run one after another, also with make -j.
STEP = $(MAKE) --no-print-directory

env:
	deploy/compose/env.sh "$(ENV_FILE)"

# Ready within 3 minutes, the build of the images aside. control is ready only
# once the key of the administrator is in its database: the storages it needs
# start first, then the topics ("make health" sends through them) and its
# migrations, then everything.
up:
	$(call BUILD,$(IMAGES))
	$(DC) up -d --no-build --wait --wait-timeout 180 kafka postgres
	$(DC) --profile tools run --rm -T --no-deps kafkactl topics
	$(DC) run --rm -T --no-deps control migrate
	$(DC) $(OBS_PROFILE) up -d --no-build --wait --wait-timeout 180

# Volumes stay unless VOLUMES=1. Without the compose file, so that it works
# without the file of secrets: everything is found by the name of the project.
down:
	docker compose -p dsp-lab down --remove-orphans $(if $(filter 1,$(VOLUMES)),--volumes)

logs:
	@test -n "$(SVC)" || { echo "make logs SVC=<name>"; exit 1; }
	$(DC) $(OBS_PROFILE) logs --tail=200 -f $(SVC)

health:
	deploy/compose/health.sh

# Each service applies its own migrations under its own account. The images are
# built first: "compose run" would take an old one with the same tag.
migrate:
	$(call BUILD,kafkactl control billing analytics lab)
	$(DC) --profile tools run --rm -T --no-deps kafkactl topics
	$(DC) run --rm -T --no-deps control migrate
	$(DC) run --rm -T --no-deps billing migrate
	$(DC) run --rm -T --no-deps analytics migrate
	$(DC) run --rm -T --no-deps lab migrate

# After "make migrate": runs it once more and fails if anything was changed.
migrate-check:
	deploy/compose/migrate-check.sh

# Rights in the storages, networks and file folders of the running system, after
# "make up" and "make migrate".
access:
	deploy/compose/check-access.sh

# State of the containers and tails of their logs, with the secrets hidden.
diag:
	deploy/compose/diag.sh

# For CI: creates the builder BUILDX_BUILDER and keeps the layers with the Go
# modules in the folder BUILD_CACHE. The builds that follow use this builder.
build-cache:
	deploy/compose/build-cache.sh "$(BUILD_CACHE)"

image:
	@test -z "$(SVC)" || test -n "$(filter $(SVC),$(IMAGES))" || { echo "unknown SVC=$(SVC): want one of $(IMAGES)"; exit 1; }
	$(call BUILD,$(if $(SVC),$(SVC),$(IMAGES)))

# Replaces one service and touches nothing else.
deploy:
	@test -n "$(filter $(SVC),$(PROGRAMS))" && test "$(words $(SVC))" = 1 || { echo "make deploy SVC=<one of: $(PROGRAMS)>, got '$(SVC)'"; exit 1; }
	$(DC) build $(SVC)
	$(DC) up -d --no-build --no-deps --force-recreate --wait --wait-timeout 180 $(SVC)

# Tool versions are pinned in tools/*go.mod, apart from the dependencies of the
# programs.
gen:
	go tool -modfile=tools/go.mod buf generate

# gofmt, go vet and the tests that need no containers: up to 30 seconds.
check-fast:
	@$(STEP) fmt
	@$(STEP) vet
	pkgs=$$(sh tools/scope.sh); go test -short $$pkgs

check:
	@$(STEP) fmt
	@$(STEP) vet
	@$(STEP) lint
	@$(STEP) lint-ci
	@$(STEP) test-race
	@$(STEP) test-tools
	@$(STEP) fuzz
	@$(STEP) vuln
	@$(STEP) boundaries

boundaries:
	@$(STEP) boundaries-imports
	@$(STEP) boundaries-db
	@$(STEP) boundaries-buf-lint
	@$(STEP) boundaries-buf-breaking

lease-test:
	deploy/compose/lease-test.sh

# --- Steps of the targets above.

fmt:
	@sh tools/fmt.sh

vet:
	pkgs=$$(sh tools/scope.sh); go vet $$pkgs
	@test -n "$(SVC)" || go -C tools/repocheck vet ./...

lint:
	@$(STEP) lint-go
	@$(STEP) lint-own

lint-go:
	sh tools/lint.sh

# Floating point in money code, nolint, a rule for each service.
lint-own:
	go -C tools/repocheck run . -root ../..

# The workflows of GitHub.
lint-ci:
	sh tools/actionlint.sh

test-race:
	pkgs=$$(sh tools/scope.sh); go test -race -count=1 $$pkgs

# The rules are tried on deliberate violations, in a copy of the repository.
test-tools:
	@test -n "$(SVC)" || go -C tools/repocheck test -race -count=1 -timeout 30m ./...

# With SVC only the targets whose package the program uses.
FUZZ = platform/token:FuzzOpenToken services/bidder/internal/openrtb:FuzzParseRequest

fuzz:
	@pkgs=$$(sh tools/scope.sh); targets=""; \
	for t in $(FUZZ); do \
	if test -z "$(SVC)" || echo "$$pkgs" | grep -qx "dsp-lab/$${t%:*}"; then targets="$$targets $$t"; fi; \
	done; \
	if test -n "$$targets"; then sh tools/fuzz.sh $$targets; fi

vuln:
	sh tools/vuln.sh

# The compiler refuses a foreign internal package, depguard the rest.
boundaries-imports:
	go build ./...
	SVC= sh tools/lint.sh --enable-only depguard
	@$(STEP) lint-own

boundaries-buf-lint:
	go tool -modfile=tools/go.mod buf lint

boundaries-buf-breaking:
	sh tools/buf-breaking.sh

# Rights in the storages; STORES narrows the list.
boundaries-db:
	deploy/compose/boundaries-db.sh $(STORES)

# The campaigns of the profile, sent to the running control: "lab seed" on the
# computer.
seed:
	@exec sh deploy/compose/lab.sh seed

# Benchmarks against bench/baseline.txt through benchstat; SAVE=1 writes that
# file instead.
bench:
	sh tools/bench.sh

# "lab run" and "lab ab" on the stand that runs; nothing is built. "exec": on
# Ctrl-C no shell in between dies before lab has brought the services back.
run:
	@exec sh deploy/compose/lab.sh run

ab:
	@exec sh deploy/compose/lab.sh ab

# The whole system and a short run with its checks (TZ 9.3), also in CI. The
# stand stays up: "make down" stops it.
e2e:
	@$(STEP) up
	@$(STEP) migrate
	@$(STEP) seed
	@exec $(STEP) run S=smoke ALLOW_UNPINNED=1 RPS= DURATION= SEED= SET=

# --- Targets of later stages (TZ 12).
kind-e2e cluster-up cluster-down:
	@echo "make $@ появится на этапе 8"; exit 1
