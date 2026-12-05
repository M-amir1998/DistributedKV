#!/usr/bin/env bash
# Secret scan. Prefers gitleaks (native binary, else the pinned container
# image); falls back to a conservative regex scan of tracked + staged files and
# says so explicitly. Never prints matched secret values.
set -euo pipefail
cd "$(dirname "$0")/../.."
GITLEAKS_IMAGE="${GITLEAKS_IMAGE:-zricethezav/gitleaks:v8.30.1}"

if command -v gitleaks >/dev/null 2>&1; then
  gitleaks git --redact --no-banner . && gitleaks git --pre-commit --staged --redact --no-banner .
  exit $?
fi
if command -v docker >/dev/null 2>&1 && docker image inspect "$GITLEAKS_IMAGE" >/dev/null 2>&1; then
  SRC="$(pwd -W 2>/dev/null || pwd)"
  run() { MSYS_NO_PATHCONV=1 docker run --rm -v "${SRC}:/repo:ro" -e GIT_CONFIG_COUNT=1       -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0='*' "$GITLEAKS_IMAGE" "$@"; }
  echo "== gitleaks: committed history"; run git --redact --no-banner /repo
  echo "== gitleaks: staged changes"; run git --pre-commit --staged --redact --no-banner /repo
  exit $?
fi

echo "gitleaks unavailable: running fallback regex scan (weaker than gitleaks)"
pattern='(AKIA[0-9A-Z]{16}|gh[pousr]_[A-Za-z0-9]{30,}|-----BEGIN ([A-Z]+ )?PRIVATE KEY-----|xox[baprs]-[A-Za-z0-9-]{10,}|sk-[A-Za-z0-9]{32,}|AIza[0-9A-Za-z_-]{35})'
files=$( { git ls-files; git diff --cached --name-only; } | sort -u)
hits=0
for f in $files; do
  [[ -f "$f" ]] || continue
  if grep -IEq "$pattern" "$f"; then echo "possible secret in: $f"; hits=1; fi
done
if [[ $hits -ne 0 ]]; then echo "secret scan FAILED"; exit 1; fi
echo "fallback secret scan: no findings"
