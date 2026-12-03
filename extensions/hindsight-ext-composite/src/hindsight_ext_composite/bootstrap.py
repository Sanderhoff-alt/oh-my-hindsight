"""Pre-flight bootstrapper CLI (`omh-bootstrap`) for OMH_ENABLED_EXTENSIONS."""

from __future__ import annotations

import os
import re
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

from dotenv import dotenv_values, find_dotenv

from hindsight_ext_composite.lifecycle import BRIDGE_HTTP_CLASS
from hindsight_ext_composite.manifest import (
    EXCLUSIVE_KINDS,
    EXTENSION_KIND_SPECS,
    ExtensionPackageManifest,
    ManifestError,
    discover_manifests,
    parse_enabled_extensions,
    toposort_manifests,
)

ENV_ENABLED_EXTENSIONS = "OMH_ENABLED_EXTENSIONS"
_MANUAL_OVERRIDE_RE = re.compile(
    rf"^HINDSIGHT_API_({'|'.join(sorted(p for p, _ in EXTENSION_KIND_SPECS.values()))})_(EXTENSION|TARGETS)$"
)


class BootstrapError(RuntimeError):
    """Raised when OMH_ENABLED_EXTENSIONS validation or expansion fails."""


def _find_manual_override_keys(mapping: Mapping[str, str | None]) -> list[str]:
    return sorted(k for k, v in mapping.items() if _MANUAL_OVERRIDE_RE.match(k) and v and str(v).strip())


def resolve_bootstrap_env(
    environ: Mapping[str, str],
    manifests: Mapping[str, ExtensionPackageManifest],
    *,
    dotenv_map: Mapping[str, str | None] | None = None,
) -> tuple[dict[str, str], list[ExtensionPackageManifest]]:
    """Validate OMH_ENABLED_EXTENSIONS against manifests and expand HINDSIGHT_API_* vars."""
    resolved = dict(environ)
    enabled_ids = parse_enabled_extensions(resolved.get(ENV_ENABLED_EXTENSIONS))
    if not enabled_ids:
        return resolved, []

    if dotenv_conflicts := _find_manual_override_keys(dotenv_map or {}):
        raise BootstrapError(
            f"Conflicting configuration in .env: cannot mix {ENV_ENABLED_EXTENSIONS} with manual "
            f"{', '.join(dotenv_conflicts)} overrides (load_dotenv(..., override=True) would clobber expansion)"
        )
    if env_conflicts := _find_manual_override_keys(resolved):
        raise BootstrapError(
            f"Conflicting environment variables: cannot mix {ENV_ENABLED_EXTENSIONS} with manual "
            f"{', '.join(env_conflicts)} overrides"
        )
    if missing_packages := [pkg_id for pkg_id in enabled_ids if pkg_id not in manifests]:
        available = ", ".join(sorted(manifests)) or "<none>"
        raise BootstrapError(
            f"Unknown extension package(s) in {ENV_ENABLED_EXTENSIONS}: {', '.join(missing_packages)} (discovered: {available})"
        )

    enabled_set = set(enabled_ids)
    if missing_deps := [f"{p!r} requires {d!r}" for p in enabled_ids for d in manifests[p].requires if d not in enabled_set]:
        raise BootstrapError(f"Unsatisfied extension dependencies: {'; '.join(missing_deps)}")

    try:
        active_manifests = toposort_manifests(enabled_ids, manifests)
    except ManifestError as exc:
        raise BootstrapError(str(exc)) from exc

    for kind in sorted(EXCLUSIVE_KINDS):
        if len(owners := [m.id for m in active_manifests if kind in m.extensions]) > 1:
            raise BootstrapError(f"Exclusive extension point {kind!r} cannot be shared by multiple packages: {', '.join(owners)}")

    missing_envs = [
        f"{m.id}: {', '.join(absent)}"
        for m in active_manifests
        if (absent := [var for var in m.required_envs if not resolved.get(var, "").strip()])
    ]
    if missing_envs:
        raise BootstrapError(f"Missing required environment variable(s): {'; '.join(missing_envs)}")

    inject_bridge = any(
        m.has_migrations or m.file_parsers or "operation_validator" in m.extensions or "memory_defense" in m.extensions
        for m in active_manifests
    )
    for kind, (prefix, composite_path) in EXTENSION_KIND_SPECS.items():
        targets = [m.extensions[kind] for m in active_manifests if kind in m.extensions]
        if kind == "http" and inject_bridge and BRIDGE_HTTP_CLASS not in targets:
            targets.insert(0, BRIDGE_HTTP_CLASS)
        if not targets:
            continue
        ext_var = f"HINDSIGHT_API_{prefix}_EXTENSION"
        if len(targets) == 1:
            resolved[ext_var] = targets[0]
        else:
            if composite_path is None:  # pragma: no cover
                raise BootstrapError(f"Extension point {kind!r} is not composable")
            resolved[ext_var] = composite_path
            resolved[f"HINDSIGHT_API_{prefix}_TARGETS"] = ",".join(targets)

    return resolved, active_manifests


def prepare_environment(
    *,
    manifests: Mapping[str, ExtensionPackageManifest] | None = None,
    dotenv_path: Path | str | None = None,
) -> tuple[dict[str, str], list[ExtensionPackageManifest]]:
    """Read `.env` (`override=True` precedence), discover entry points, validate, and expand env."""
    found = str(dotenv_path) if dotenv_path is not None else find_dotenv(usecwd=True)
    dotenv_map = dict(dotenv_values(found)) if found else {}
    merged_env = {**os.environ, **{k: v for k, v in dotenv_map.items() if v is not None}}
    return resolve_bootstrap_env(merged_env, discover_manifests() if manifests is None else manifests, dotenv_map=dotenv_map)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for `omh-bootstrap`."""
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0] in ("-h", "--help"):
        print(
            "Usage: omh-bootstrap [--print-env] [--] <command> [args...]\n\n"
            "Validates OMH_ENABLED_EXTENSIONS against registered entry points,\n"
            "expands HINDSIGHT_API_<TYPE>_EXTENSION / *_TARGETS, and execs <command>.",
            file=sys.stdout if args else sys.stderr,
        )
        return 0 if args else 2

    print_only = args[0] == "--print-env"
    if print_only:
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
        for k in sorted(k for k in resolved_env if _MANUAL_OVERRIDE_RE.match(k)):
            print(f"{k}={resolved_env[k]}")
        return 0

    os.execvpe(args[0], args, {**resolved_env, "_OMH_BOOTSTRAPPED": "1"})
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
