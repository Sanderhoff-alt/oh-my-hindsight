"""Pre-flight bootstrapper CLI (`omh-bootstrap`) for OMH_ENABLED_EXTENSIONS."""

from __future__ import annotations

import heapq
import os
import re
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

from dotenv import dotenv_values, find_dotenv

from hindsight_ext_composite.manifest import (
    EXCLUSIVE_KINDS,
    EXTENSION_KIND_SPECS,
    ExtensionPackageManifest,
    discover_manifests,
)

ENV_ENABLED_EXTENSIONS = "OMH_ENABLED_EXTENSIONS"

_KNOWN_PREFIXES = {prefix for prefix, _ in EXTENSION_KIND_SPECS.values()}
_MANUAL_OVERRIDE_RE = re.compile(
    rf"^HINDSIGHT_API_({'|'.join(sorted(_KNOWN_PREFIXES))})_(EXTENSION|TARGETS)$"
)


class BootstrapError(RuntimeError):
    """Raised when OMH_ENABLED_EXTENSIONS validation or expansion fails."""


def parse_enabled_extensions(raw: str | None) -> list[str]:
    """Parse comma-separated package IDs, stripping whitespace and preserving order."""
    if not raw or not raw.strip():
        return []
    seen: list[str] = []
    for part in raw.split(","):
        pkg_id = part.strip()
        if pkg_id and pkg_id not in seen:
            seen.append(pkg_id)
    return seen


def _find_manual_override_keys(mapping: Mapping[str, str | None]) -> list[str]:
    return sorted(
        key for key, value in mapping.items() if _MANUAL_OVERRIDE_RE.match(key) and value and str(value).strip()
    )


def _toposort_manifests(
    enabled_ids: list[str],
    manifests: Mapping[str, ExtensionPackageManifest],
) -> list[ExtensionPackageManifest]:
    """Topologically order active manifests by `requires`, preserving declared order on ties."""
    order = {pkg_id: idx for idx, pkg_id in enumerate(enabled_ids)}
    enabled_set = set(enabled_ids)

    indegree: dict[str, int] = {pkg_id: 0 for pkg_id in enabled_ids}
    dependents: dict[str, list[str]] = {pkg_id: [] for pkg_id in enabled_ids}
    for pkg_id in enabled_ids:
        for dep in manifests[pkg_id].requires:
            if dep in enabled_set:
                indegree[pkg_id] += 1
                dependents[dep].append(pkg_id)

    heap: list[tuple[int, str]] = [(order[pkg_id], pkg_id) for pkg_id, deg in indegree.items() if deg == 0]
    heapq.heapify(heap)

    ordered: list[ExtensionPackageManifest] = []
    while heap:
        _, current = heapq.heappop(heap)
        ordered.append(manifests[current])
        for child_id in dependents[current]:
            indegree[child_id] -= 1
            if indegree[child_id] == 0:
                heapq.heappush(heap, (order[child_id], child_id))

    if len(ordered) != len(enabled_ids):
        remaining = [pkg_id for pkg_id in enabled_ids if indegree[pkg_id] > 0]
        raise BootstrapError(f"Cyclic package dependency detected among: {', '.join(remaining)}")

    return ordered


def resolve_bootstrap_env(
    environ: Mapping[str, str],
    manifests: Mapping[str, ExtensionPackageManifest],
    *,
    dotenv_map: Mapping[str, str | None] | None = None,
) -> tuple[dict[str, str], list[ExtensionPackageManifest]]:
    """Validate OMH_ENABLED_EXTENSIONS against manifests and expand HINDSIGHT_API_* vars.

    Returns ``(resolved_env, active_manifests)``. Does not mutate ``environ``.
    """
    resolved = dict(environ)
    enabled_ids = parse_enabled_extensions(resolved.get(ENV_ENABLED_EXTENSIONS))
    if not enabled_ids:
        return resolved, []

    dotenv_conflicts = _find_manual_override_keys(dotenv_map or {})
    if dotenv_conflicts:
        raise BootstrapError(
            f"Conflicting configuration in .env: cannot mix {ENV_ENABLED_EXTENSIONS} with manual "
            f"{', '.join(dotenv_conflicts)} overrides (load_dotenv(..., override=True) would clobber expansion)"
        )

    env_conflicts = _find_manual_override_keys(resolved)
    if env_conflicts:
        raise BootstrapError(
            f"Conflicting environment variables: cannot mix {ENV_ENABLED_EXTENSIONS} with manual "
            f"{', '.join(env_conflicts)} overrides"
        )

    missing_packages = [pkg_id for pkg_id in enabled_ids if pkg_id not in manifests]
    if missing_packages:
        available = ", ".join(sorted(manifests)) or "<none>"
        raise BootstrapError(
            f"Unknown extension package(s) in {ENV_ENABLED_EXTENSIONS}: "
            f"{', '.join(missing_packages)} (discovered: {available})"
        )

    enabled_set = set(enabled_ids)
    missing_deps: list[str] = []
    for pkg_id in enabled_ids:
        for dep in manifests[pkg_id].requires:
            if dep not in enabled_set:
                missing_deps.append(f"{pkg_id!r} requires {dep!r}")
    if missing_deps:
        raise BootstrapError(f"Unsatisfied extension dependencies: {'; '.join(missing_deps)}")

    active_manifests = _toposort_manifests(enabled_ids, manifests)

    for kind in sorted(EXCLUSIVE_KINDS):
        owners = [m.id for m in active_manifests if kind in m.extensions]
        if len(owners) > 1:
            raise BootstrapError(
                f"Exclusive extension point {kind!r} cannot be shared by multiple packages: {', '.join(owners)}"
            )

    missing_envs: list[str] = []
    for manifest in active_manifests:
        absent = [var for var in manifest.required_envs if not resolved.get(var, "").strip()]
        if absent:
            missing_envs.append(f"{manifest.id}: {', '.join(absent)}")
    if missing_envs:
        raise BootstrapError(f"Missing required environment variable(s): {'; '.join(missing_envs)}")

    for kind, (prefix, composite_path) in EXTENSION_KIND_SPECS.items():
        targets = [m.extensions[kind] for m in active_manifests if kind in m.extensions]
        if not targets:
            continue
        ext_var = f"HINDSIGHT_API_{prefix}_EXTENSION"
        targets_var = f"HINDSIGHT_API_{prefix}_TARGETS"
        if len(targets) == 1:
            resolved[ext_var] = targets[0]
        else:
            if composite_path is None:  # pragma: no cover - guarded by EXCLUSIVE_KINDS above
                raise BootstrapError(f"Extension point {kind!r} is not composable")
            resolved[ext_var] = composite_path
            resolved[targets_var] = ",".join(targets)

    return resolved, active_manifests


def _read_dotenv_values(dotenv_path: Path | str | None = None) -> dict[str, str | None]:
    """Read discovered `.env` key/value pairs without mutating `os.environ`."""
    found = str(dotenv_path) if dotenv_path is not None else find_dotenv(usecwd=True)
    if not found:
        return {}
    return dict(dotenv_values(found))


def prepare_environment(
    *,
    manifests: Mapping[str, ExtensionPackageManifest] | None = None,
    dotenv_path: Path | str | None = None,
) -> tuple[dict[str, str], list[ExtensionPackageManifest]]:
    """Read `.env` (`override=True` precedence), discover entry points, validate, and expand env."""
    dotenv_map = _read_dotenv_values(dotenv_path=dotenv_path)
    merged_env = dict(os.environ)
    for key, value in dotenv_map.items():
        if value is not None:
            merged_env[key] = value
    discovered = discover_manifests() if manifests is None else manifests
    return resolve_bootstrap_env(merged_env, discovered, dotenv_map=dotenv_map)


def _format_expansion_lines(resolved_env: Mapping[str, str]) -> list[str]:
    keys = sorted(k for k in resolved_env if _MANUAL_OVERRIDE_RE.match(k))
    return [f"{k}={resolved_env[k]}" for k in keys]


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for `omh-bootstrap`."""
    args = list(sys.argv[1:] if argv is None else argv)

    if not args or args[0] in ("-h", "--help"):
        print(
            "Usage: omh-bootstrap [--print-env] [--] <command> [args...]\n"
            "\n"
            "Validates OMH_ENABLED_EXTENSIONS against registered entry points,\n"
            "expands HINDSIGHT_API_<TYPE>_EXTENSION / *_TARGETS, and execs <command>.",
            file=sys.stdout if args else sys.stderr,
        )
        return 0 if args else 2

    print_only = False
    if args[0] == "--print-env":
        print_only = True
        args = args[1:]

    if args and args[0] == "--":
        args = args[1:]

    if not print_only and not args:
        print("omh-bootstrap: error: missing target command", file=sys.stderr)
        return 2

    try:
        resolved_env, _ = prepare_environment()
    except (BootstrapError, ValueError) as exc:
        print(f"omh-bootstrap: error: {exc}", file=sys.stderr)
        return 1

    if print_only:
        for line in _format_expansion_lines(resolved_env):
            print(line)
        return 0

    exec_env = dict(resolved_env)
    exec_env["_OMH_BOOTSTRAPPED"] = "1"
    os.execvpe(args[0], args, exec_env)
    return 0  # unreachable unless mocked in tests


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
