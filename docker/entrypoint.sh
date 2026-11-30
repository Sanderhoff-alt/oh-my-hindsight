#!/usr/bin/env bash
# Unified oh-my-hindsight runtime entrypoint wrapper.
# Prepends /app/omh-bin so upstream start-all.sh invokes hindsight-api through omh-bootstrap.
set -euo pipefail

export PATH="/app/omh-bin:/app/api/.venv/bin:${PATH}"
exec /app/start-all.sh "$@"
