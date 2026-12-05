#!/usr/bin/env bash
# Local mirror of the Jenkins "fast gates": module verification, format, vet,
# unit tests. Usage: scripts/ci/check.sh
set -euo pipefail
export GOTOOLCHAIN=local
cd "$(dirname "$0")/../.."

echo "== go version"; go version
echo "== go mod verify"; go mod verify
echo "== gofmt"
unformatted=$(gofmt -l . || true)
if [[ -n "$unformatted" ]]; then echo "gofmt needed:"; echo "$unformatted"; exit 1; fi
echo "== go vet"; go vet ./...
echo "== go test"; go test -count=1 ./...
echo "== OK"
