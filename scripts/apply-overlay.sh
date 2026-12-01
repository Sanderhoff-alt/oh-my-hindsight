#!/usr/bin/env bash
# =============================================================================
# oh-my-hindsight Control Plane Workspace Assembly Script
#
# Assembles a buildable Control Plane workspace outside upstream/hindsight by:
#   1. Copying upstream/hindsight package metadata, TypeScript SDK, and CP
#   2. Applying control-plane/patches/*.patch cleanly in lexical order
#   3. Copying control-plane/overlay/ and isolated extensions/*/ui/ folders
#   4. Optionally installing dependencies, running tests/typecheck, and building
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
UPSTREAM_DIR="${REPO_ROOT}/upstream/hindsight"

TARGET_DIR="${REPO_ROOT}/build"
CLEAN_TARGET=false
SOURCE_ONLY=false
SYNC_ONLY=false
RUN_TEST=false
RUN_COVERAGE=false
RUN_BUILD=false

usage() {
  cat <<'EOF'
Usage: scripts/apply-overlay.sh [OPTIONS]

Options:
  --target <dir>   Output workspace directory (default: <repo>/build)
  --clean          Remove target directory completely before assembling
  --source-only    Only assemble patched source files (skip npm install/build/test)
  --sync-only      Refresh overlay + extensions/*/ui into an existing workspace
  --test           Run Vitest suite (TZ=UTC) and tsc --noEmit after assembly
  --coverage       Enable scoped V8 coverage report on custom extension sources (implies --test)
  --build          Build TS client, Next.js Control Plane, and standalone bundle
  -h, --help       Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --target)
      [[ $# -ge 2 ]] || { echo "Error: --target requires a directory argument" >&2; exit 2; }
      TARGET_DIR="$2"
      shift 2
      ;;
    --clean)
      CLEAN_TARGET=true
      shift
      ;;
    --source-only)
      SOURCE_ONLY=true
      shift
      ;;
    --sync-only)
      SYNC_ONLY=true
      shift
      ;;
    --test)
      RUN_TEST=true
      shift
      ;;
    --coverage)
      RUN_TEST=true
      RUN_COVERAGE=true
      shift
      ;;
    --build)
      RUN_BUILD=true
      shift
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

if [[ "${SOURCE_ONLY}" == "true" && ( "${RUN_TEST}" == "true" || "${RUN_BUILD}" == "true" ) ]]; then
  echo "Error: --source-only cannot be combined with --test or --build" >&2
  exit 2
fi

resolve_abs_path() {
  local target="$1"
  local suffix=""
  while [[ ! -e "${target}" ]]; do
    local parent
    parent="$(dirname "${target}")"
    if [[ "${parent}" == "${target}" ]]; then
      break
    fi
    suffix="/$(basename "${target}")${suffix}"
    target="${parent}"
  done
  if [[ -d "${target}" ]]; then
    echo "$(cd "${target}" && pwd -P)${suffix}"
  elif [[ -e "${target}" ]]; then
    local dir base
    dir="$(cd "$(dirname "${target}")" && pwd -P)"
    base="$(basename "${target}")"
    echo "${dir}/${base}${suffix}"
  else
    echo "${target}${suffix}"
  fi
}

UPSTREAM_REAL="$(resolve_abs_path "${UPSTREAM_DIR}")"
TARGET_REAL="$(resolve_abs_path "${TARGET_DIR}")"

case "${TARGET_REAL}" in
  "${UPSTREAM_REAL}"|"${UPSTREAM_REAL}/"*)
    echo "Error: --target must not point inside upstream/hindsight (${TARGET_REAL})" >&2
    exit 1
    ;;
esac

if [[ "${CLEAN_TARGET}" == "true" ]]; then
  rm -rf "${TARGET_REAL}"
fi

mkdir -p "${TARGET_REAL}"
TARGET_DIR="$(cd "${TARGET_REAL}" && pwd -P)"
CP_TARGET="${TARGET_DIR}/hindsight-control-plane"

copy_overlays() {
  if [[ -d "${REPO_ROOT}/control-plane/overlay" ]]; then
    cp -a "${REPO_ROOT}/control-plane/overlay/." "${CP_TARGET}/"
    rm -f "${CP_TARGET}/.gitkeep"
  fi

  local ext_dir ui_dir ext_name
  for ext_dir in "${REPO_ROOT}"/extensions/*/; do
    [[ -d "${ext_dir}" ]] || continue
    ui_dir="${ext_dir}ui"
    [[ -d "${ui_dir}" ]] || continue
    ext_name="$(basename "${ext_dir}")"
    mkdir -p "${CP_TARGET}/src/extensions/${ext_name}"
    cp -a "${ui_dir}/." "${CP_TARGET}/src/extensions/${ext_name}/"
    rm -f "${CP_TARGET}/src/extensions/${ext_name}/.gitkeep"
  done
}

assemble_source() {
  local preserved_cp_nm=""
  local preserved_client_nm=""
  local preserved_next_cache=""
  local lockfile_matches=true
  if [[ -f "${TARGET_DIR}/package-lock.json" ]] && ! cmp -s "${TARGET_DIR}/package-lock.json" "${UPSTREAM_DIR}/package-lock.json"; then
    lockfile_matches=false
  fi

  cleanup_assemble_tmp() {
    rm -rf "${TARGET_DIR}/.omh-tmp-cp-node-modules.$$" \
      "${TARGET_DIR}/.omh-tmp-client-node-modules.$$" \
      "${TARGET_DIR}/.omh-tmp-next-cache.$$"
  }
  trap cleanup_assemble_tmp EXIT RETURN

  if [[ "${lockfile_matches}" == "true" ]]; then
    if [[ -d "${CP_TARGET}/node_modules" ]]; then
      preserved_cp_nm="${TARGET_DIR}/.omh-tmp-cp-node-modules.$$"
      rm -rf "${preserved_cp_nm}"
      mv "${CP_TARGET}/node_modules" "${preserved_cp_nm}"
    fi
    if [[ -d "${TARGET_DIR}/hindsight-clients/typescript/node_modules" ]]; then
      preserved_client_nm="${TARGET_DIR}/.omh-tmp-client-node-modules.$$"
      rm -rf "${preserved_client_nm}"
      mv "${TARGET_DIR}/hindsight-clients/typescript/node_modules" "${preserved_client_nm}"
    fi
    if [[ -d "${CP_TARGET}/.next/cache" ]]; then
      preserved_next_cache="${TARGET_DIR}/.omh-tmp-next-cache.$$"
      rm -rf "${preserved_next_cache}"
      mv "${CP_TARGET}/.next/cache" "${preserved_next_cache}"
    fi
  elif [[ -f "${TARGET_DIR}/package-lock.json" ]]; then
    echo "[apply-overlay] Upstream package-lock.json changed; invalidating cached node_modules and .next/cache"
    rm -rf "${TARGET_DIR}/node_modules"
  fi

  rm -rf "${TARGET_DIR}/hindsight-control-plane" "${TARGET_DIR}/hindsight-clients" \
    "${TARGET_DIR}/hindsight-api-slim" "${TARGET_DIR}/hindsight-docs" \
    "${TARGET_DIR}/package.json" "${TARGET_DIR}/package-lock.json"

  mkdir -p "${TARGET_DIR}/hindsight-clients"
  cp "${UPSTREAM_DIR}/package.json" "${UPSTREAM_DIR}/package-lock.json" "${TARGET_DIR}/"
  cp -a "${UPSTREAM_DIR}/hindsight-clients/typescript" "${TARGET_DIR}/hindsight-clients/typescript"
  cp -a "${UPSTREAM_DIR}/hindsight-control-plane" "${CP_TARGET}"

  if [[ -d "${UPSTREAM_DIR}/hindsight-api-slim" ]]; then
    ln -sfn "${UPSTREAM_DIR}/hindsight-api-slim" "${TARGET_DIR}/hindsight-api-slim"
  fi
  if [[ -d "${UPSTREAM_DIR}/hindsight-docs" ]]; then
    ln -sfn "${UPSTREAM_DIR}/hindsight-docs" "${TARGET_DIR}/hindsight-docs"
  fi

  local patches=()
  if [[ -d "${REPO_ROOT}/control-plane/patches" ]]; then
    while IFS= read -r -d '' patch_file; do
      patches+=("${patch_file}")
    done < <(find "${REPO_ROOT}/control-plane/patches" -maxdepth 1 -type f -name '*.patch' -print0 | LC_ALL=C sort -z)
  fi

  if (( ${#patches[@]} > 0 )); then
    for patch_file in "${patches[@]}"; do
      echo "[apply-overlay] Applying $(basename "${patch_file}")"
      (cd "${CP_TARGET}" && env -u GIT_DIR -u GIT_WORK_TREE git apply "${patch_file}")
    done
  fi

  copy_overlays
  if [[ -n "${preserved_cp_nm}" ]]; then
    rm -rf "${CP_TARGET}/node_modules"
    mv "${preserved_cp_nm}" "${CP_TARGET}/node_modules"
  fi
  if [[ -n "${preserved_client_nm}" ]]; then
    rm -rf "${TARGET_DIR}/hindsight-clients/typescript/node_modules"
    mv "${preserved_client_nm}" "${TARGET_DIR}/hindsight-clients/typescript/node_modules"
  fi
  if [[ -n "${preserved_next_cache}" ]]; then
    mkdir -p "${CP_TARGET}/.next"
    rm -rf "${CP_TARGET}/.next/cache"
    mv "${preserved_next_cache}" "${CP_TARGET}/.next/cache"
  fi
  echo "[apply-overlay] Assembled source tree at ${TARGET_DIR} (${#patches[@]} patch(es))"
}

if [[ "${SYNC_ONLY}" == "true" ]]; then
  if [[ ! -d "${CP_TARGET}" ]]; then
    echo "Error: --sync-only target does not exist yet: ${CP_TARGET}" >&2
    exit 1
  fi
  copy_overlays
  echo "[apply-overlay] Synced overlay and extension UI folders into ${CP_TARGET}"
else
  assemble_source
fi

if [[ "${SOURCE_ONLY}" == "true" ]]; then
  exit 0
fi

# By default (no flags), assemble source and exit unless --test or --build is requested.
if [[ "${RUN_TEST}" != "true" && "${RUN_BUILD}" != "true" ]]; then
  exit 0
fi

(
  cd "${TARGET_DIR}"
  if [[ ! -d node_modules ]] || { [[ ! -x node_modules/.bin/tsup ]] && [[ ! -x hindsight-clients/typescript/node_modules/.bin/tsup ]]; }; then
    npm ci --ignore-scripts --workspace=hindsight-clients/typescript --workspace=hindsight-control-plane --include-workspace-root=false
  fi
  npm run build --workspace=hindsight-clients/typescript

  if [[ "${RUN_COVERAGE}" == "true" ]]; then
    vitest_version="$(node -p 'require(require.resolve("vitest/package.json", { paths: [process.cwd(), "./hindsight-control-plane"] })).version')"
    if ! node -e 'const p = [process.cwd(), "./hindsight-control-plane"]; if (require(require.resolve("@vitest/coverage-v8/package.json", { paths: p })).version !== require(require.resolve("vitest/package.json", { paths: p })).version) process.exit(1)' >/dev/null 2>&1; then
      npm install --no-save --ignore-scripts --no-audit --no-fund \
        --workspace=hindsight-control-plane --include-workspace-root=false \
        "@vitest/coverage-v8@${vitest_version}"
    fi
  fi

  # npm workspace hoisting can leave optional native bindings missing for lightningcss/tailwindcss.
  if ! node -e 'require("lightningcss"); require("@tailwindcss/postcss"); require("@tailwindcss/node")' >/dev/null 2>&1; then
    rm -rf node_modules/lightningcss node_modules/@tailwindcss
    repair_pkgs=(lightningcss @tailwindcss/postcss @tailwindcss/node)
    if [[ "${RUN_COVERAGE}" == "true" ]]; then
      repair_pkgs+=("@vitest/coverage-v8@${vitest_version}")
    fi
    npm install --no-save --no-audit --no-fund \
      --workspace=hindsight-control-plane --include-workspace-root=false \
      "${repair_pkgs[@]}"
  fi

  if [[ "${RUN_TEST}" == "true" ]]; then
    if [[ "${RUN_COVERAGE}" == "true" ]]; then
      TZ=UTC npx --workspace=hindsight-control-plane vitest run \
        --coverage \
        --coverage.provider=v8 \
        --coverage.include='src/extensions/**' \
        --coverage.include='src/app/api/ext/**' \
        --coverage.include='src/app/**/ext/**' \
        --coverage.exclude='**/*.d.ts' \
        --coverage.reporter=text \
        --coverage.reporter=json-summary \
        --coverage.reportsDirectory=coverage
    else
      TZ=UTC npm test --workspace=hindsight-control-plane
    fi
    npx --workspace=hindsight-control-plane tsc --noEmit
  fi

  if [[ "${RUN_BUILD}" == "true" ]]; then
    npm run build --workspace=hindsight-control-plane
    test -f hindsight-control-plane/standalone/server.js
  fi
)
