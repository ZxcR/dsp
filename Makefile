.PHONY: check bench gomod gen env up down logs health migrate image deploy

# Secrets of Compose; "make env" creates the file.
ENV_FILE ?= .env
# Memory set: 8gb or 12gb (deploy/compose/limits-*.env).
LIMITS ?= 8gb
# 0 leaves Prometheus, Grafana and Pyroscope out.
OBS ?= 1
export ENV_FILE LIMITS OBS

DC = deploy/compose/dc.sh
OBS_PROFILE = $(if $(filter 0,$(OBS)),,--profile obs)
PROGRAMS = bidder tracker budgeter profiler analytics control billing trainer lab
IMAGES = $(PROGRAMS) kafkactl
# Images are built one at a time: parallel Go builds need too much memory.
BUILD = for s in $(1); do $(DC) --profile tools build $$s || exit 1; done

env:
	deploy/compose/env.sh "$(ENV_FILE)"

# Ready within 3 minutes, the build of the images aside. The topics are created
# here too, so that "make health" can send its message.
up:
	$(call BUILD,$(IMAGES))
	$(DC) $(OBS_PROFILE) up -d --no-build --wait --wait-timeout 180
	$(DC) --profile tools run --rm -T --no-deps kafkactl topics

# Volumes stay.
down:
	$(DC) --profile obs --profile lease --profile tools down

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

image:
	@test -z "$(SVC)" || test -n "$(filter $(SVC),$(IMAGES))" || { echo "unknown SVC=$(SVC): want one of $(IMAGES)"; exit 1; }
	$(call BUILD,$(if $(SVC),$(SVC),$(IMAGES)))

# Replaces one service and touches nothing else.
deploy:
	@test -n "$(filter $(SVC),$(PROGRAMS))" && test "$(words $(SVC))" = 1 || { echo "make deploy SVC=<one of: $(PROGRAMS)>, got '$(SVC)'"; exit 1; }
	$(DC) build $(SVC)
	$(DC) up -d --no-build --no-deps --force-recreate --wait --wait-timeout 180 $(SVC)

gomod:
	@test -f go.mod || { echo "Нет go.mod: Go-модуль ещё не создан, проверять нечего"; exit 1; }

check: gomod
	@out=$$(gofmt -l .); test -z "$$out" || { echo "Не отформатированы:"; echo "$$out"; exit 1; }
	go vet ./...
	golangci-lint run ./...
	go test -race ./...

bench: gomod
	go test -run '^$$' -bench . -benchmem ./...

# Tool versions are pinned in tools/go.mod, apart from the dependencies of the programs.
gen: gomod
	go tool -modfile=tools/go.mod buf generate
