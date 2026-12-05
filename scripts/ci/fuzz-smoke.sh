#!/usr/bin/env bash
# Bounded fuzz smoke: runs every fuzz target for FUZZTIME (default 10s).
# Extended fuzzing: FUZZTIME=10m scripts/ci/fuzz-smoke.sh
# The fuzz cache lives in GOCACHE (outside the repository).
set -euo pipefail
export GOTOOLCHAIN=local
cd "$(dirname "$0")/../.."
FUZZTIME="${FUZZTIME:-10s}"
status=0
while IFS= read -r line; do
  file="${line%%:*}"
  name=$(sed -E 's/^.*func (Fuzz[A-Za-z0-9_]+).*/\1/' <<<"$line")
  pkg="./$(dirname "$file")"
  echo "== $pkg $name ($FUZZTIME)"
  if ! go test -run '^$' -fuzz "^${name}\$" -fuzztime "$FUZZTIME" "$pkg"; then status=1; fi
done < <(grep -rn --include='*_test.go' -E '^func Fuzz[A-Za-z0-9_]+\(' internal pkg | sort)
exit $status
