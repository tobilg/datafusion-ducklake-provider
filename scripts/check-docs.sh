#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

failures=0

check_absent() {
  local pattern="$1"
  local description="$2"
  shift 2

  if rg -n --glob '!scripts/check-docs.sh' "$pattern" "$@"; then
    echo "documentation check failed: $description" >&2
    failures=1
  fi
}

check_absent 'docs/ducklake-docs\.md' \
  "public docs must not link to the git-excluded DuckLake spec mirror" \
  README.md CONTRIBUTING.md docs scripts crates

check_absent '\bPRD\b|milestone-specific|A4 audit|unsupported DuckLake feature in this phase' \
  "public docs, scripts, and user-facing errors must not expose internal planning language" \
  README.md CONTRIBUTING.md docs scripts crates

check_absent 'run-a4-local-audit|run-read-fidelity-audit' \
  "public docs must not mention removed legacy test wrappers" \
  README.md CONTRIBUTING.md docs scripts crates

check_absent 'object-store-aws' \
  "public docs and scripts must use the vendor-neutral object-store-s3 feature name" \
  README.md CONTRIBUTING.md docs scripts crates

if (( failures != 0 )); then
  exit 1
fi

echo "documentation checks passed"
