#!/usr/bin/env bash
# =============================================================================
# oh-my-hindsight Docker Packaging Smoke Test
#
# Verifies built Docker images end-to-end without requiring external LLM/ML deps:
#   1. Standalone image: PATH wrapper precedence, omh-bootstrap pre-flight checks,
#      live dual-process zero-extension baseline (hindsight-api + pg0 + Control Plane,
#      Control Plane BFF -> API -> pg0 bank roundtrip, closed-by-default /api/ext),
#      and live active-extension backend smoke (OMH_ENABLED_EXTENSIONS="pg_bank_sharding,voice_memory":
#      manifest composition, omh-worker parity, pg0 self-managed migrations,
#      ShardedPostgresMemories bank creation, CompositeHttpExtension /ext/voice route,
#      and /files/retain parser="qianfan_asr" enqueue without Qianfan API key).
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
ACTIVE_STANDALONE_CONTAINER="omh-standalone-active-smoke-$$"
CP_CONTAINER="omh-cp-only-smoke-$$"
TMP_WAV=""

cleanup() {
  docker rm -f "${STANDALONE_CONTAINER}" "${ACTIVE_STANDALONE_CONTAINER}" "${CP_CONTAINER}" >/dev/null 2>&1 || true
  [[ -n "${TMP_WAV}" ]] && rm -f "${TMP_WAV}" || true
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

check_api_ready() {
  curl -sf --connect-timeout 2 --max-time 5 "http://127.0.0.1:${API_PORT}/health" >/dev/null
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

  echo "[PASS] Standalone zero-extension baseline checks passed."

  # Stop baseline container to free API_PORT and runner memory before active-extension smoke.
  docker rm -f "${STANDALONE_CONTAINER}" >/dev/null 2>&1 || true

  verify_standalone_active_extensions "${image}"
}

verify_standalone_active_extensions() {
  local image="$1"
  local active_exts="pg_bank_sharding,voice_memory"
  local bank_id="ci-active-smoke-bank"
  echo "[smoke-docker] Verifying standalone active-extension backend: OMH_ENABLED_EXTENSIONS=${active_exts}"

  # 1. Verify omh-bootstrap manifest resolution & composition AND omh-worker entrypoint parity
  #    without requiring EXT_VOICE_MEMORY_QIANFAN_API_KEY on the API/bootstrap container.
  local bootstrap_env
  bootstrap_env="$(docker run --rm \
    -e OMH_ENABLED_EXTENSIONS="${active_exts}" \
    --entrypoint /bin/bash "${image}" -c '
      omh-bootstrap --print-env &&
      /app/omh-bin/hindsight-worker --help >/dev/null
    ')"
  grep -qx 'HINDSIGHT_API_MEMORIES_EXTENSION=pg_bank_sharding:ShardedPostgresMemories' <<<"${bootstrap_env}"
  grep -qx 'HINDSIGHT_API_HTTP_EXTENSION=hindsight_ext_composite:CompositeHttpExtension' <<<"${bootstrap_env}"
  grep -qx 'HINDSIGHT_API_HTTP_TARGETS=hindsight_ext_composite:OmhLifecycleBridgeHttpExtension,voice_memory\.http_extension:VoiceMemoryHttpExtension' <<<"${bootstrap_env}"

  # 2. Boot live standalone container with active backend extensions on pg0 (API-only; CP proxy tracked in #38).
  docker run -d --name "${ACTIVE_STANDALONE_CONTAINER}" -p "${API_PORT}:8888" \
    -e HINDSIGHT_ENABLE_API=true \
    -e HINDSIGHT_ENABLE_CP=false \
    -e HINDSIGHT_API_LLM_PROVIDER=mock \
    -e HINDSIGHT_API_SKIP_LLM_VERIFICATION=true \
    -e HINDSIGHT_API_EMBEDDINGS_PROVIDER=openai \
    -e HINDSIGHT_API_EMBEDDINGS_OPENAI_API_KEY=dummy \
    -e HINDSIGHT_API_RERANKER_PROVIDER=rrf \
    -e OMH_ENABLED_EXTENSIONS="${active_exts}" \
    "${image}" >/dev/null

  wait_for_container "${ACTIVE_STANDALONE_CONTAINER}" 120 check_api_ready

  # 3. Verify self-managed Alembic migrations ran cleanly on pg0 for both extensions.
  docker exec "${ACTIVE_STANDALONE_CONTAINER}" /app/api/.venv/bin/python -c '
import pg0
from sqlalchemy import create_engine, text
from sqlalchemy.pool import NullPool

uri = pg0.Pg0(
    name="hindsight",
    username="hindsight",
    password="hindsight",
    database="hindsight",
).info().uri
assert uri, "pg0 instance URI not found"
engine = create_engine(uri, poolclass=NullPool)
try:
    with engine.connect() as conn:
        for table in (
            "_omh_pg_bank_sharding.alembic_version_ext_pg_bank_sharding",
            "_omh_voice_memory.alembic_version_ext_voice_memory",
        ):
            ver = conn.execute(text(f"SELECT version_num FROM {table}")).scalar()
            assert ver, f"Missing migration version in {table}"
        assert conn.execute(text("SELECT to_regclass(\x27_omh_pg_bank_sharding.bank_storage_routes\x27)")).scalar()
        assert conn.execute(text("SELECT to_regclass(\x27_omh_voice_memory.asr_usage\x27)")).scalar()
finally:
    engine.dispose()
'

  # 4. Verify live backend endpoints & hooks:
  #    - Bank creation routes cleanly through ShardedPostgresMemories.
  #    - GET /ext/voice/v1/banks/{bank_id}/asr-usage returns HTTP 200 via CompositeHttpExtension.
  #    - POST /v1/default/banks/{bank_id}/files/retain with parser="qianfan_asr" enqueues cleanly.
  local bank_resp usage_resp retain_resp
  bank_resp="$(curl -sf --connect-timeout 2 --max-time 10 -X PUT -H 'Content-Type: application/json' \
    -d '{"name":"CI Active Smoke Bank"}' \
    "http://127.0.0.1:${API_PORT}/v1/default/banks/${bank_id}")"
  grep -Eq "\"bank_id\"[[:space:]]*:[[:space:]]*\"${bank_id}\"" <<<"${bank_resp}"

  usage_resp="$(curl -sf --connect-timeout 2 --max-time 10 \
    "http://127.0.0.1:${API_PORT}/ext/voice/v1/banks/${bank_id}/asr-usage")"
  grep -Eq "\"bank_id\"[[:space:]]*:[[:space:]]*\"${bank_id}\"" <<<"${usage_resp}"
  grep -Eq '"total"[[:space:]]*:[[:space:]]*0' <<<"${usage_resp}"

  TMP_WAV="$(mktemp /tmp/omh-smoke-XXXXXX.wav)"
  printf 'RIFF\x26\x00\x00\x00WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00\x80\x3e\x00\x00\x00\x7d\x00\x00\x02\x00\x10\x00data\x02\x00\x00\x00\x01\x00' > "${TMP_WAV}"
  retain_resp="$(curl -sf --connect-timeout 2 --max-time 15 -X POST \
    -F "files=@${TMP_WAV};type=audio/wav;filename=smoke.wav" \
    -F 'request={"parser":"qianfan_asr"}' \
    "http://127.0.0.1:${API_PORT}/v1/default/banks/${bank_id}/files/retain")"
  grep -q '"operation_ids"' <<<"${retain_resp}"

  echo "[PASS] Standalone active-extension backend smoke checks passed."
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
