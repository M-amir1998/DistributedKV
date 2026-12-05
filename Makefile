# DistributedKV developer entry points. Every target is a thin wrapper around
# plain `go` commands so the same steps can be run on Windows without make.
GO        ?= go
PKGS      ?= ./...
BIN       ?= bin
LDFLAGS   ?= -s -w
export GOTOOLCHAIN ?= local

.PHONY: all build test test-short race vet fmt fmt-check fuzz-smoke sim integration bench-small check clean-bin

all: check build

build:
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN)/ ./cmd/...

test:
	$(GO) test -count=1 $(PKGS)

test-short:
	$(GO) test -short -count=1 $(PKGS)

# The race detector needs cgo; on Windows without gcc use scripts/ci/race-docker.sh.
race:
	$(GO) test -race -count=1 $(PKGS)

vet:
	$(GO) vet $(PKGS)

fmt:
	gofmt -w .

fmt-check:
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

fuzz-smoke:
	bash scripts/ci/fuzz-smoke.sh

sim:
	$(GO) test -count=1 -run 'TestSim' ./internal/simulator/...

integration:
	$(GO) test -count=1 -tags integration ./tests/...

bench-small:
	$(GO) run ./cmd/dkv-bench -profile small

check: fmt-check vet test

clean-bin:
	rm -rf $(BIN)
