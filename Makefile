.PHONY: check bench gomod gen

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
