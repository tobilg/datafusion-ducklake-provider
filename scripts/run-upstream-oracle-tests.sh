#!/usr/bin/env bash
set -euo pipefail

# Compatibility wrapper for the all-backend upstream DuckLake oracle gate.
# The implementation lives in scripts/test-release.sh so local and CI execution
# share the same tiered runner.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
exec "$ROOT_DIR/scripts/test-release.sh" "$@"
