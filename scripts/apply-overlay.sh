#!/usr/bin/env bash
# oh-my-hindsight Control Plane Workspace Assembly Script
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
    --target) [[ $# -ge 2 ]] || { echo "Error: --target requires a directory argument" >&2; exit 2; }; TARGET_DIR="$2"; shift 2 ;;
    --clean) CLEAN_TARGET=true; shift ;;
    --source-only) SOURCE_ONLY=true; shift ;;
    --sync-only) SYNC_ONLY=true; shift ;;
    --test) RUN_TEST=true; shift ;;
    --coverage) RUN_TEST=true; RUN_COVERAGE=true; shift ;;
    --build) RUN_BUILD=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

if [[ "${SOURCE_ONLY}" == "true" && ( "${RUN_TEST}" == "true" || "${RUN_BUILD}" == "true" ) ]]; then
  echo "Error: --source-only cannot be combined with --test or --build" >&2
  exit 2
fi

resolve_abs_path() {
  local target="$1" suffix="" parent
  while [[ ! -e "${target}" ]]; do
    parent="$(dirname "${target}")"
    [[ "${parent}" != "${target}" ]] || break
    suffix="/$(basename "${target}")${suffix}"
    target="${parent}"
  done
  if [[ -d "${target}" ]]; then
    echo "$(cd "${target}" && pwd -P)${suffix}"
  elif [[ -e "${target}" ]]; then
    echo "$(cd "$(dirname "${target}")" && pwd -P)/$(basename "${target}")${suffix}"
  else
    echo "${target}${suffix}"
  fi
}

UPSTREAM_REAL="$(resolve_abs_path "${UPSTREAM_DIR}")"
TARGET_REAL="$(resolve_abs_path "${TARGET_DIR}")"
case "${TARGET_REAL}" in
  "${UPSTREAM_REAL}"|"${UPSTREAM_REAL}/"*)
    echo "Error: --target must not point inside upstream/hindsight (${TARGET_REAL})" >&2
    exit 1 ;;
esac

[[ "${CLEAN_TARGET}" == "true" ]] && rm -rf "${TARGET_REAL}"
mkdir -p "${TARGET_REAL}"
TARGET_DIR="$(cd "${TARGET_REAL}" && pwd -P)"
CP_TARGET="${TARGET_DIR}/hindsight-control-plane"

copy_overlays() {
  if [[ -d "${REPO_ROOT}/control-plane/overlay" ]]; then
    cp -a "${REPO_ROOT}/control-plane/overlay/." "${CP_TARGET}/"
    rm -f "${CP_TARGET}/.gitkeep"
  fi
  local ext_dir ext_name
  for ext_dir in "${REPO_ROOT}"/extensions/*/; do
    [[ -d "${ext_dir}ui" ]] || continue
    ext_name="$(basename "${ext_dir}")"
    mkdir -p "${CP_TARGET}/src/extensions/${ext_name}"
    cp -a "${ext_dir}ui/." "${CP_TARGET}/src/extensions/${ext_name}/"
    rm -f "${CP_TARGET}/src/extensions/${ext_name}/.gitkeep"
  done
}

assemble_source() {
  local cache_dirs=("hindsight-control-plane/node_modules" "hindsight-clients/typescript/node_modules" "hindsight-control-plane/.next/cache")
  local stash_root="${TARGET_DIR}/.omh-tmp-cache.$$"
  trap 'rm -rf "${TARGET_DIR}/.omh-tmp-cache.$$"' EXIT RETURN

  if [[ ! -f "${TARGET_DIR}/package-lock.json" ]] || cmp -s "${TARGET_DIR}/package-lock.json" "${UPSTREAM_DIR}/package-lock.json"; then
    for rel in "${cache_dirs[@]}"; do
      if [[ -d "${TARGET_DIR}/${rel}" ]]; then
        mkdir -p "$(dirname "${stash_root}/${rel}")"
        mv "${TARGET_DIR}/${rel}" "${stash_root}/${rel}"
      fi
    done
  else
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

  for sub in hindsight-api-slim hindsight-docs; do
    [[ -d "${UPSTREAM_DIR}/${sub}" ]] && ln -sfn "${UPSTREAM_DIR}/${sub}" "${TARGET_DIR}/${sub}"
  done

  local patches=() patch_file
  if [[ -d "${REPO_ROOT}/control-plane/patches" ]]; then
    while IFS= read -r -d '' patch_file; do
      patches+=("${patch_file}")
    done < <(find "${REPO_ROOT}/control-plane/patches" -maxdepth 1 -type f -name '*.patch' -print0 | LC_ALL=C sort -z)
  fi
  for patch_file in "${patches[@]+"${patches[@]}"}"; do
    echo "[apply-overlay] Applying $(basename "${patch_file}")"
    (cd "${CP_TARGET}" && env -u GIT_DIR -u GIT_WORK_TREE git apply "${patch_file}")
  done

  copy_overlays
  for rel in "${cache_dirs[@]}"; do
    if [[ -d "${stash_root}/${rel}" ]]; then
      mkdir -p "$(dirname "${TARGET_DIR}/${rel}")"
      rm -rf "${TARGET_DIR:?}/${rel}"
      mv "${stash_root}/${rel}" "${TARGET_DIR}/${rel}"
    fi
  done
  echo "[apply-overlay] Assembled source tree at ${TARGET_DIR} (${#patches[@]} patch(es))"
}

if [[ "${SYNC_ONLY}" == "true" ]]; then
  [[ -d "${CP_TARGET}" ]] || { echo "Error: --sync-only target does not exist yet: ${CP_TARGET}" >&2; exit 1; }
  copy_overlays
  echo "[apply-overlay] Synced overlay and extension UI folders into ${CP_TARGET}"
else
  assemble_source
fi

if [[ "${SOURCE_ONLY}" == "true" || ( "${RUN_TEST}" != "true" && "${RUN_BUILD}" != "true" ) ]]; then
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
        --workspace=hindsight-control-plane --include-workspace-root=false "@vitest/coverage-v8@${vitest_version}"
    fi
  fi

  if ! node -e 'require("lightningcss"); require("@tailwindcss/postcss"); require("@tailwindcss/node")' >/dev/null 2>&1; then
    rm -rf node_modules/lightningcss node_modules/@tailwindcss
    repair_pkgs=(lightningcss @tailwindcss/postcss @tailwindcss/node)
    [[ "${RUN_COVERAGE}" == "true" ]] && repair_pkgs+=("@vitest/coverage-v8@${vitest_version}")
    npm install --no-save --no-audit --no-fund --workspace=hindsight-control-plane --include-workspace-root=false "${repair_pkgs[@]}"
  fi

  if [[ "${RUN_TEST}" == "true" ]]; then
    if [[ "${RUN_COVERAGE}" == "true" ]]; then
      TZ=UTC npx --workspace=hindsight-control-plane vitest run --coverage --coverage.provider=v8 \
        --coverage.include='src/extensions/**' --coverage.include='src/app/api/ext/**' --coverage.include='src/app/**/ext/**' \
        --coverage.exclude='**/*.d.ts' --coverage.thresholds.lines=85 \
        --coverage.reporter=text --coverage.reporter=json-summary --coverage.reportsDirectory=coverage
    else
      TZ=UTC npm test --workspace=hindsight-control-plane
    fi
    npx --workspace=hindsight-control-plane tsc --noEmit
    omh_lint_paths=()
    for rel in src/extensions src/app/api/ext src/app/*/ext; do
      [[ -e "hindsight-control-plane/${rel}" ]] && omh_lint_paths+=("${rel}")
    done
    if (( ${#omh_lint_paths[@]} > 0 )); then
      npx --workspace=hindsight-control-plane eslint --rule 'complexity: ["error", 15]' "${omh_lint_paths[@]}"
    fi
  fi

  if [[ "${RUN_BUILD}" == "true" ]]; then
    npm run build --workspace=hindsight-control-plane
    test -f hindsight-control-plane/standalone/server.js
  fi
)
