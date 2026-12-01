#!/usr/bin/env bash
# =============================================================================
# oh-my-hindsight Docker Packaging Smoke Test
#
# Verifies built Docker images end-to-end without requiring external LLM/ML deps:
#   1. Standalone image: PATH wrapper precedence, omh-bootstrap pre-flight checks,
#      live dual-process startup (hindsight-api + pg0 + Control Plane),
#      Control Plane BFF -> API -> pg0 bank roundtrip, and closed-by-default /api/ext.
#   2. cp-only Alpine image: runtime OMH_ENABLED_EXTENSIONS gating via /api/ext.
# =============================================================================
set -euo pipefail

STANDALONE_IMAGE=""
CP_IMAGE=""
CLEANUP_IMAGES=false
API_PORT=18888
CP_PORT=19999
CP_ONLY_PORT=19998

usage() {
  cat <<'EOF'
Usage: scripts/smoke-docker.sh [OPTIONS]

Options:
  --standalone <image>  Standalone Docker image tag to verify
  --cp <image>          Control-Plane-only (Alpine) Docker image tag to verify
  --cleanup-images      Remove tested image tags on exit (useful for CI)
  --api-port <port>     Host port mapped to API 8888 (default: 18888)
  --cp-port <port>      Host port mapped to standalone CP 9999 (default: 19999)
  --cp-only-port <port> Host port mapped to cp-only 9999 (default: 19998)
  -h, --help            Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --standalone)
      [[ $# -ge 2 ]] || { echo "Error: --standalone requires an image tag" >&2; exit 2; }
      STANDALONE_IMAGE="$2"
      shift 2
      ;;
    --cp)
      [[ $# -ge 2 ]] || { echo "Error: --cp requires an image tag" >&2; exit 2; }
      CP_IMAGE="$2"
      shift 2
      ;;
    --cleanup-images)
      CLEANUP_IMAGES=true
      shift
      ;;
    --api-port)
      [[ $# -ge 2 ]] || { echo "Error: --api-port requires a port" >&2; exit 2; }
      API_PORT="$2"
      shift 2
      ;;
    --cp-port)
      [[ $# -ge 2 ]] || { echo "Error: --cp-port requires a port" >&2; exit 2; }
      CP_PORT="$2"
      shift 2
      ;;
    --cp-only-port)
      [[ $# -ge 2 ]] || { echo "Error: --cp-only-port requires a port" >&2; exit 2; }
      CP_ONLY_PORT="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ -z "${STANDALONE_IMAGE}" && -z "${CP_IMAGE}" ]]; then
  echo "Error: at least one of --standalone or --cp must be provided" >&2
  usage >&2
  exit 2
fi

STANDALONE_CONTAINER="omh-standalone-smoke-$$"
CP_CONTAINER="omh-cp-only-smoke-$$"

cleanup() {
  docker rm -f "${STANDALONE_CONTAINER}" "${CP_CONTAINER}" >/dev/null 2>&1 || true
  if [[ "${CLEANUP_IMAGES}" == "true" ]]; then
    local to_remove=()
    [[ -n "${STANDALONE_IMAGE}" ]] && to_remove+=("${STANDALONE_IMAGE}")
    [[ -n "${CP_IMAGE}" ]] && to_remove+=("${CP_IMAGE}")
    if (( ${#to_remove[@]} > 0 )); then
      docker rmi -f "${to_remove[@]}" >/dev/null 2>&1 || true
    fi
  fi
}
trap cleanup EXIT

wait_for_container() {
  local container="$1"
  local timeout_sec="$2"
  shift 2

  for _ in $(seq 1 "${timeout_sec}"); do
    if "$@"; then
      return 0
    fi
    if [[ "$(docker inspect -f '{{.State.Running}}' "${container}" 2>/dev/null || true)" != "true" ]]; then
      echo "[FAIL] Container ${container} exited unexpectedly:" >&2
      docker logs "${container}" >&2 || true
      return 1
    fi
    sleep 1
  done

  echo "[FAIL] Timed out after ${timeout_sec}s waiting for ${container}:" >&2
  docker logs "${container}" >&2 || true
  return 1
}

check_standalone_ready() {
  curl -sf --connect-timeout 2 --max-time 5 "http://127.0.0.1:${API_PORT}/health" >/dev/null &&
    curl -sf --connect-timeout 2 --max-time 5 "http://127.0.0.1:${CP_PORT}/api/version" >/dev/null
}

check_cp_only_ready() {
  local resp
  resp="$(curl -sf --connect-timeout 2 --max-time 5 "http://127.0.0.1:${CP_ONLY_PORT}/api/ext" || true)"
  grep -q '"billing"' <<<"${resp}" && grep -q '"audit"' <<<"${resp}"
}

verify_standalone() {
  local image="$1"
  echo "[smoke-docker] Verifying standalone image: ${image}"

  # Verify PATH prioritizes omh-bin wrappers and omh-bootstrap invokes hindsight-api/worker cleanly.
  docker run --rm --entrypoint /bin/bash "${image}" -c '
    test "$(command -v hindsight-api)" = "/app/omh-bin/hindsight-api" &&
    test "$(command -v hindsight-worker)" = "/app/omh-bin/hindsight-worker" &&
    hindsight-api --help >/dev/null &&
    hindsight-worker --help >/dev/null &&
    python -c "import hindsight_api, hindsight_ext_composite"
  '

  # Verify omh-bootstrap fails fast (exit 1, not 127 command-not-found) on unknown extension.
  local rc=0
  local err
  err="$(docker run --rm -e OMH_ENABLED_EXTENSIONS=nonexistent --entrypoint /bin/bash "${image}" -c 'omh-bootstrap --print-env' 2>&1)" || rc=$?
  if [[ "${rc}" -ne 1 ]] || ! grep -q "Unknown extension package" <<<"${err}"; then
    echo "[FAIL] Expected omh-bootstrap exit 1 with unknown extension error, got rc=${rc}: ${err}" >&2
    return 1
  fi

  # Boot live dual-process standalone container (omh-bootstrap -> hindsight-api + pg0 + Control Plane).
  docker run -d --name "${STANDALONE_CONTAINER}" -p "${API_PORT}:8888" -p "${CP_PORT}:9999" \
    -e HINDSIGHT_ENABLE_API=true \
    -e HINDSIGHT_ENABLE_CP=true \
    -e HINDSIGHT_API_LLM_PROVIDER=mock \
    -e HINDSIGHT_API_SKIP_LLM_VERIFICATION=true \
    -e HINDSIGHT_API_EMBEDDINGS_PROVIDER=openai \
    -e HINDSIGHT_API_EMBEDDINGS_OPENAI_API_KEY=dummy \
    -e HINDSIGHT_API_RERANKER_PROVIDER=rrf \
    -e OMH_ENABLED_EXTENSIONS="" \
    "${image}" >/dev/null

  wait_for_container "${STANDALONE_CONTAINER}" 120 check_standalone_ready

  # Verify Control Plane BFF -> API -> pg0 PostgreSQL roundtrip and Seam 2 closed-by-default proxy.
  local ext_resp ver_resp banks_resp ext_status
  ext_resp="$(curl -sf --connect-timeout 2 --max-time 10 "http://127.0.0.1:${CP_PORT}/api/ext")"
  grep -q '{"enabledExtensions":\[\]}' <<<"${ext_resp}"

  ver_resp="$(curl -sf --connect-timeout 2 --max-time 10 "http://127.0.0.1:${CP_PORT}/api/version")"
  grep -q 'api_version' <<<"${ver_resp}"

  curl -sf --connect-timeout 2 --max-time 10 -X POST -H 'Content-Type: application/json' \
    -d '{"bank_id":"ci-smoke-bank"}' "http://127.0.0.1:${CP_PORT}/api/banks" >/dev/null
  banks_resp="$(curl -sf --connect-timeout 2 --max-time 10 "http://127.0.0.1:${CP_PORT}/api/banks")"
  grep -q '"ci-smoke-bank"' <<<"${banks_resp}"

  ext_status="$(curl -s --connect-timeout 2 --max-time 10 -o /dev/null -w '%{http_code}' "http://127.0.0.1:${CP_PORT}/api/ext/billing/status")"
  test "${ext_status}" = "403"

  echo "[PASS] Standalone image smoke checks passed."
}

verify_cp_only() {
  local image="$1"
  echo "[smoke-docker] Verifying cp-only Alpine image: ${image}"

  docker run -d --name "${CP_CONTAINER}" -p "${CP_ONLY_PORT}:9999" \
    -e OMH_ENABLED_EXTENSIONS="billing,audit" \
    "${image}" >/dev/null

  wait_for_container "${CP_CONTAINER}" 30 check_cp_only_ready
  echo "[PASS] cp-only image smoke checks passed."
}

if [[ -n "${STANDALONE_IMAGE}" ]]; then
  verify_standalone "${STANDALONE_IMAGE}"
fi

if [[ -n "${CP_IMAGE}" ]]; then
  verify_cp_only "${CP_IMAGE}"
fi
