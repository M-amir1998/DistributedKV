#!/usr/bin/env bash
# Runs the race detector inside a pinned Debian-based Go image. Needed on
# Windows hosts without a C toolchain (the race detector requires cgo).
# The source tree is mounted read-only; build, module and test temp
# directories live inside the container filesystem.
set -euo pipefail
IMAGE="${DKV_GO_IMAGE:-golang:1.27.4-bookworm}"
PKGS="${*:-./...}"
cd "$(dirname "$0")/../.."
SRC="$(pwd -W 2>/dev/null || pwd)"
MSYS_NO_PATHCONV=1 docker run --rm \
  --memory 3g --cpus 4 \
  -v "${SRC}:/src:ro" \
  -e GOTOOLCHAIN=local -e GOFLAGS=-mod=readonly -e CGO_ENABLED=1 \
  -w /work "${IMAGE}" \
  bash -c "cp -r /src/. /work && go test -race -count=1 -timeout 20m ${PKGS}"
