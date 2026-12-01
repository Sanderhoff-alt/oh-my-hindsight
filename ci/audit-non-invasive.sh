#!/usr/bin/env bash
#
# audit-non-invasive.sh
# Non-invasive compliance audit for oh-my-hindsight.
#
# Gate 1: Verify upstream/hindsight submodule matches its pinned gitlink and
#         has zero staged, unstaged, or untracked modifications.
# Gate 2: Dry-run control-plane/patches/*.patch sequentially against a clean
#         temporary copy of upstream/hindsight/hindsight-control-plane.
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="${OH_MY_HINDSIGHT_ROOT:-$(cd "${SCRIPT_DIR}/.." && pwd)}"
UPSTREAM_DIR="${ROOT_DIR}/upstream/hindsight"
PATCH_DIR="${ROOT_DIR}/control-plane/patches"

CLEANLINESS_ONLY=false
while [[ $# -gt 0 ]]; do
  case "$1" in
    --cleanliness-only|-c)
      CLEANLINESS_ONLY=true
      shift
      ;;
    --help|-h)
      echo "Usage: $0 [--cleanliness-only|-c]"
      exit 0
      ;;
    *)
      echo "FATAL: Unknown option: $1 (supported: --cleanliness-only, -c, --help, -h)" >&2
      exit 1
      ;;
  esac
done

echo "======================================================================"
echo "          oh-my-hindsight Non-Invasive Compliance Audit"
echo "======================================================================"
echo "Project root : ${ROOT_DIR}"
echo "Upstream dir : ${UPSTREAM_DIR}"

AUDIT_FAILURES=0

# ---------------------------------------------------------------------------
# Gate 1: Upstream Submodule Non-Invasiveness & Cleanliness
# ---------------------------------------------------------------------------
echo ""
echo "--> Gate 1: Submodule Cleanliness & Git Diff Audit"

if [[ ! -d "${UPSTREAM_DIR}/.git" && ! -f "${UPSTREAM_DIR}/.git" ]]; then
  echo "[FAIL] Upstream submodule not initialized at ${UPSTREAM_DIR}" >&2
  echo "       Run: git submodule update --init" >&2
  exit 1
fi

PINNED_COMMIT="$(git -C "${ROOT_DIR}" rev-parse :upstream/hindsight 2>/dev/null || true)"
ACTUAL_COMMIT="$(git -C "${UPSTREAM_DIR}" rev-parse HEAD 2>/dev/null || true)"
if [[ -n "${PINNED_COMMIT}" && -n "${ACTUAL_COMMIT}" && "${PINNED_COMMIT}" != "${ACTUAL_COMMIT}" ]]; then
  echo "[FAIL] Upstream submodule commit differs from pinned gitlink:" >&2
  echo "       Pinned: ${PINNED_COMMIT}" >&2
  echo "       Actual: ${ACTUAL_COMMIT}" >&2
  AUDIT_FAILURES=$((AUDIT_FAILURES + 1))
else
  echo "[PASS] Upstream submodule matches pinned gitlink: ${ACTUAL_COMMIT:-<unknown>}"
fi

if ! git -C "${UPSTREAM_DIR}" diff --quiet; then
  echo "[FAIL] Upstream submodule has unstaged modifications:" >&2
  git -C "${UPSTREAM_DIR}" diff --stat >&2
  AUDIT_FAILURES=$((AUDIT_FAILURES + 1))
else
  echo "[PASS] git -C upstream/hindsight diff --quiet: zero unstaged changes."
fi

if ! git -C "${UPSTREAM_DIR}" diff --cached --quiet; then
  echo "[FAIL] Upstream submodule has staged modifications:" >&2
  git -C "${UPSTREAM_DIR}" diff --cached --stat >&2
  AUDIT_FAILURES=$((AUDIT_FAILURES + 1))
else
  echo "[PASS] git -C upstream/hindsight diff --cached --quiet: zero staged changes."
fi

SUBMODULE_PORCELAIN="$(git -C "${UPSTREAM_DIR}" status --porcelain)"
if [[ -n "${SUBMODULE_PORCELAIN}" ]]; then
  echo "[FAIL] Upstream submodule contains untracked or dirty files:" >&2
  echo "${SUBMODULE_PORCELAIN}" >&2
  AUDIT_FAILURES=$((AUDIT_FAILURES + 1))
else
  echo "[PASS] git -C upstream/hindsight status --porcelain: working tree clean."
fi

if [[ "${CLEANLINESS_ONLY}" == "true" ]]; then
  echo ""
  if [[ ${AUDIT_FAILURES} -eq 0 ]]; then
    echo ">>> SUBMODULE CLEANLINESS AUDIT: PASSED (0 issues) <<<"
    exit 0
  fi
  echo ">>> SUBMODULE CLEANLINESS AUDIT: FAILED (${AUDIT_FAILURES} issues) <<<" >&2
  exit 1
fi

# ---------------------------------------------------------------------------
# Gate 2: Control-Plane Patch Dry-Run Check
# ---------------------------------------------------------------------------
echo ""
echo "--> Gate 2: Control-Plane Patches Compatibility Check"

PATCHES=()
if [[ -d "${PATCH_DIR}" ]]; then
  while IFS= read -r -d '' patch_file; do
    PATCHES+=("${patch_file}")
  done < <(find "${PATCH_DIR}" -maxdepth 1 -type f -name '*.patch' -print0 | LC_ALL=C sort -z)
fi

if (( ${#PATCHES[@]} == 0 )); then
  echo "[INFO] No patch files found under ${PATCH_DIR}; patch dry-run skipped."
else
  UPSTREAM_CP_DIR="${UPSTREAM_DIR}/hindsight-control-plane"
  if [[ ! -d "${UPSTREAM_CP_DIR}" ]]; then
    echo "[FAIL] Control-plane directory missing at ${UPSTREAM_CP_DIR}" >&2
    AUDIT_FAILURES=$((AUDIT_FAILURES + 1))
  else
    TMP_CP="$(mktemp -d)"
    trap 'rm -rf "${TMP_CP}"' EXIT
    cp -a "${UPSTREAM_CP_DIR}/." "${TMP_CP}/"

    for patch_file in "${PATCHES[@]}"; do
      patch_name="$(basename "${patch_file}")"
      # Strip git env vars if running inside a hook or nested git invocation.
      if (cd "${TMP_CP}" && env -u GIT_DIR -u GIT_WORK_TREE git apply --check "${patch_file}" && env -u GIT_DIR -u GIT_WORK_TREE git apply "${patch_file}"); then
        echo "[PASS] Patch applies cleanly: ${patch_name}"
      else
        echo "[FAIL] Patch failed to apply: ${patch_name}" >&2
        AUDIT_FAILURES=$((AUDIT_FAILURES + 1))
      fi
    done
  fi
fi

# ---------------------------------------------------------------------------
# Gate 3: Cross-Extension Import Guard
# ---------------------------------------------------------------------------
echo ""
echo "--> Gate 3: Cross-Extension Import Guard"
if ! python3 -B "${SCRIPT_DIR}/../scripts/check_extension_hygiene.py" --root "${ROOT_DIR}" --cross-import; then
  AUDIT_FAILURES=$((AUDIT_FAILURES + 1))
fi

echo ""
echo "======================================================================"
if [[ ${AUDIT_FAILURES} -eq 0 ]]; then
  echo ">>> NON-INVASIVE COMPLIANCE AUDIT: PASSED (0 issues) <<<"
  exit 0
fi
echo ">>> NON-INVASIVE COMPLIANCE AUDIT: FAILED (${AUDIT_FAILURES} issues) <<<" >&2
exit 1
