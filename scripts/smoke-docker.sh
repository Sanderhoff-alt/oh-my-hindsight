#!/usr/bin/env bash
# oh-my-hindsight Docker Packaging Smoke Test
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
    --standalone) [[ $# -ge 2 ]] || { echo "Error: --standalone requires an image tag" >&2; exit 2; }; STANDALONE_IMAGE="$2"; shift 2 ;;
    --cp) [[ $# -ge 2 ]] || { echo "Error: --cp requires an image tag" >&2; exit 2; }; CP_IMAGE="$2"; shift 2 ;;
    --cleanup-images) CLEANUP_IMAGES=true; shift ;;
    --api-port) [[ $# -ge 2 ]] || { echo "Error: --api-port requires a port" >&2; exit 2; }; API_PORT="$2"; shift 2 ;;
    --cp-port) [[ $# -ge 2 ]] || { echo "Error: --cp-port requires a port" >&2; exit 2; }; CP_PORT="$2"; shift 2 ;;
    --cp-only-port) [[ $# -ge 2 ]] || { echo "Error: --cp-only-port requires a port" >&2; exit 2; }; CP_ONLY_PORT="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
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
MOCK_API_ENV=(
  -e HINDSIGHT_ENABLE_API=true
  -e HINDSIGHT_API_LLM_PROVIDER=mock
  -e HINDSIGHT_API_SKIP_LLM_VERIFICATION=true
  -e HINDSIGHT_API_EMBEDDINGS_PROVIDER=openai
  -e HINDSIGHT_API_EMBEDDINGS_OPENAI_API_KEY=dummy
  -e HINDSIGHT_API_RERANKER_PROVIDER=rrf
)

cleanup() {
  docker rm -f "${STANDALONE_CONTAINER}" "${ACTIVE_STANDALONE_CONTAINER}" "${CP_CONTAINER}" >/dev/null 2>&1 || true
  [[ -n "${TMP_WAV}" ]] && rm -f "${TMP_WAV}" || true
  if [[ "${CLEANUP_IMAGES}" == "true" ]]; then
    local to_remove=()
    [[ -n "${STANDALONE_IMAGE}" ]] && to_remove+=("${STANDALONE_IMAGE}")
    [[ -n "${CP_IMAGE}" ]] && to_remove+=("${CP_IMAGE}")
    (( ${#to_remove[@]} > 0 )) && docker rmi -f "${to_remove[@]}" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

curl_sf() { curl -sf --connect-timeout 2 --max-time 10 "$@"; }

wait_for_container() {
  local container="$1" timeout_sec="$2"
  shift 2
  for _ in $(seq 1 "${timeout_sec}"); do
    "$@" && return 0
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

check_api_ready() { curl_sf "http://127.0.0.1:${API_PORT}/health" >/dev/null; }
check_standalone_ready() { check_api_ready && curl_sf "http://127.0.0.1:${CP_PORT}/api/version" >/dev/null; }
check_cp_only_ready() {
  local resp
  resp="$(curl_sf "http://127.0.0.1:${CP_ONLY_PORT}/api/ext" || true)"
  grep -q '"billing"' <<<"${resp}" && grep -q '"audit"' <<<"${resp}"
}

verify_standalone() {
  local image="$1" rc=0 err
  echo "[smoke-docker] Verifying standalone image: ${image}"

  docker run --rm --entrypoint /bin/bash "${image}" -c '
    test "$(command -v hindsight-api)" = "/app/omh-bin/hindsight-api" &&
    test "$(command -v hindsight-worker)" = "/app/omh-bin/hindsight-worker" &&
    hindsight-api --help >/dev/null && hindsight-worker --help >/dev/null &&
    python -c "import hindsight_api, hindsight_ext_composite"
  '

  err="$(docker run --rm -e OMH_ENABLED_EXTENSIONS=nonexistent --entrypoint /bin/bash "${image}" -c 'omh-bootstrap --print-env' 2>&1)" || rc=$?
  if [[ "${rc}" -ne 1 ]] || ! grep -q "Unknown extension package" <<<"${err}"; then
    echo "[FAIL] Expected omh-bootstrap exit 1 with unknown extension error, got rc=${rc}: ${err}" >&2
    return 1
  fi

  docker run -d --name "${STANDALONE_CONTAINER}" -p "${API_PORT}:8888" -p "${CP_PORT}:9999" \
    "${MOCK_API_ENV[@]}" -e HINDSIGHT_ENABLE_CP=true -e OMH_ENABLED_EXTENSIONS="" "${image}" >/dev/null
  wait_for_container "${STANDALONE_CONTAINER}" 120 check_standalone_ready

  grep -q '{"enabledExtensions":\[\]}' <<<"$(curl_sf "http://127.0.0.1:${CP_PORT}/api/ext")"
  grep -q 'api_version' <<<"$(curl_sf "http://127.0.0.1:${CP_PORT}/api/version")"
  curl_sf -X POST -H 'Content-Type: application/json' -d '{"bank_id":"ci-smoke-bank"}' "http://127.0.0.1:${CP_PORT}/api/banks" >/dev/null
  grep -q '"ci-smoke-bank"' <<<"$(curl_sf "http://127.0.0.1:${CP_PORT}/api/banks")"
  test "$(curl -s --connect-timeout 2 --max-time 10 -o /dev/null -w '%{http_code}' "http://127.0.0.1:${CP_PORT}/api/ext/billing/status")" = "403"

  echo "[PASS] Standalone zero-extension baseline checks passed."
  docker rm -f "${STANDALONE_CONTAINER}" >/dev/null 2>&1 || true
  verify_standalone_active_extensions "${image}"
}

verify_standalone_active_extensions() {
  local image="$1" active_exts="pg_bank_sharding,voice_memory" bank_id="ci-active-smoke-bank" bootstrap_env usage_resp
  echo "[smoke-docker] Verifying standalone active-extension backend: OMH_ENABLED_EXTENSIONS=${active_exts}"

  bootstrap_env="$(docker run --rm -e OMH_ENABLED_EXTENSIONS="${active_exts}" --entrypoint /bin/bash "${image}" -c '
    omh-bootstrap --print-env && /app/omh-bin/hindsight-worker --help >/dev/null
  ')"
  grep -qx 'HINDSIGHT_API_MEMORIES_EXTENSION=pg_bank_sharding:ShardedPostgresMemories' <<<"${bootstrap_env}"
  grep -qx 'HINDSIGHT_API_HTTP_EXTENSION=hindsight_ext_composite:CompositeHttpExtension' <<<"${bootstrap_env}"
  grep -qx 'HINDSIGHT_API_HTTP_TARGETS=hindsight_ext_composite:OmhLifecycleBridgeHttpExtension,voice_memory\.http_extension:VoiceMemoryHttpExtension' <<<"${bootstrap_env}"

  docker run -d --name "${ACTIVE_STANDALONE_CONTAINER}" -p "${API_PORT}:8888" \
    "${MOCK_API_ENV[@]}" -e HINDSIGHT_ENABLE_CP=false -e OMH_ENABLED_EXTENSIONS="${active_exts}" "${image}" >/dev/null
  wait_for_container "${ACTIVE_STANDALONE_CONTAINER}" 120 check_api_ready

  docker exec "${ACTIVE_STANDALONE_CONTAINER}" /app/api/.venv/bin/python -c '
import pg0
from sqlalchemy import create_engine, text
from sqlalchemy.pool import NullPool

uri = pg0.Pg0(name="hindsight", username="hindsight", password="hindsight", database="hindsight").info().uri
assert uri, "pg0 instance URI not found"
engine = create_engine(uri, poolclass=NullPool)
try:
    with engine.connect() as conn:
        for table in ("_omh_pg_bank_sharding.alembic_version_ext_pg_bank_sharding", "_omh_voice_memory.alembic_version_ext_voice_memory"):
            assert conn.execute(text(f"SELECT version_num FROM {table}")).scalar(), f"Missing migration version in {table}"
        for reg in ("_omh_pg_bank_sharding.bank_storage_routes", "_omh_voice_memory.asr_usage"):
            assert conn.execute(text(f"SELECT to_regclass(\x27{reg}\x27)")).scalar()
finally:
    engine.dispose()
'

  grep -Eq "\"bank_id\"[[:space:]]*:[[:space:]]*\"${bank_id}\"" <<<"$(curl_sf -X PUT -H 'Content-Type: application/json' \
    -d '{"name":"CI Active Smoke Bank"}' "http://127.0.0.1:${API_PORT}/v1/default/banks/${bank_id}")"

  usage_resp="$(curl_sf "http://127.0.0.1:${API_PORT}/ext/voice/v1/banks/${bank_id}/asr-usage")"
  grep -Eq "\"bank_id\"[[:space:]]*:[[:space:]]*\"${bank_id}\"" <<<"${usage_resp}"
  grep -Eq '"total"[[:space:]]*:[[:space:]]*0' <<<"${usage_resp}"

  TMP_WAV="$(mktemp /tmp/omh-smoke-XXXXXX.wav)"
  printf 'RIFF\x26\x00\x00\x00WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00\x80\x3e\x00\x00\x00\x7d\x00\x00\x02\x00\x10\x00data\x02\x00\x00\x00\x01\x00' > "${TMP_WAV}"
  grep -q '"operation_ids"' <<<"$(curl -sf --connect-timeout 2 --max-time 15 -X POST \
    -F "files=@${TMP_WAV};type=audio/wav;filename=smoke.wav" -F 'request={"parser":"qianfan_asr"}' \
    "http://127.0.0.1:${API_PORT}/v1/default/banks/${bank_id}/files/retain")"

  echo "[PASS] Standalone active-extension backend smoke checks passed."
}

verify_cp_only() {
  local image="$1"
  echo "[smoke-docker] Verifying cp-only Alpine image: ${image}"
  docker run -d --name "${CP_CONTAINER}" -p "${CP_ONLY_PORT}:9999" -e OMH_ENABLED_EXTENSIONS="billing,audit" "${image}" >/dev/null
  wait_for_container "${CP_CONTAINER}" 30 check_cp_only_ready
  echo "[PASS] cp-only image smoke checks passed."
}

[[ -n "${STANDALONE_IMAGE}" ]] && verify_standalone "${STANDALONE_IMAGE}"
[[ -n "${CP_IMAGE}" ]] && verify_cp_only "${CP_IMAGE}"
exit 0
