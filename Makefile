# One module, go.edelbyte.io/sdk, plus the nested modules that build against it with a replace
# (see DEVELOPING.md#layout). Run every target from the directory of this Makefile.

E2E    := auth/e2e query/e2e ingest/e2e
NESTED := $(E2E) samples/quickstart samples/ingest-many-sources samples/streaming
# conformance/ holds test data in a module of its own. It is listed when this directory has it.
DATA   := $(patsubst %/go.mod,%,$(wildcard conformance/go.mod))

.PHONY: build test bench e2e fmt lint ci modules

# Every go.mod is the SDK module's or a listed nested one. A stray go.mod below this directory would take its
# directory out of ./..., and its tests would silently stop running.
modules:
	@found="$$(find . -name go.mod -not -path './.github/*' -exec dirname {} \; | sed 's#^\./##' | sort)"; \
	want="$$(printf '%s\n' . $(NESTED) $(DATA) | sort)"; \
	[ "$$found" = "$$want" ] || { echo "go.mod files: $$found" | tr '\n' ' '; echo; echo "expected: $$want" | tr '\n' ' '; echo; \
		echo "a nested go.mod takes its directory out of ./...; list a new nested module in NESTED"; exit 1; }

build:
	go build ./...
	for m in $(NESTED); do (cd $$m && go build ./...) || exit 1; done

test:
	go test -race ./...

bench:
	go test ./queryclient/... -bench=. -benchmem -run=^$$

e2e:
	for m in $(E2E); do (cd $$m && go test -v -count=1 ./...) || exit 1; done

fmt:
	gofmt -w .

lint:
	golangci-lint run ./...
	for m in $(NESTED); do (cd $$m && golangci-lint run ./...) || exit 1; done

ci: modules
	gofmt -l . | tee /dev/stderr | grep -q . && exit 1 || true
	$(MAKE) lint
	go build ./...
	go test -race ./...
	for m in $(NESTED); do (cd $$m && go build ./... && go vet ./...) || exit 1; done
