#!/usr/bin/env bash
# Thin CLI wrapper preserving scripts/sync-latest-stable.sh entrypoint.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 -B "${SCRIPT_DIR}/sync_latest_stable.py" "$@"
