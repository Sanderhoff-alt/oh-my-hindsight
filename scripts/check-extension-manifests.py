#!/usr/bin/env python3
"""Verify 1:1 consistency between backend ExtensionPackageManifests and Control Plane registry.ts."""

from __future__ import annotations

import argparse
import importlib
import importlib.util
import re
import sys
import tomllib
import types
from collections.abc import Mapping
from pathlib import Path

ENTRY_POINT_GROUP = "oh_my_hindsight.extensions"

_COMMENT_OR_STR_RE = re.compile(
    r"""
    (?P<str>"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`)
    |(?P<block>/\*[\s\S]*?\*/)
    |(?P<line>//[^\n]*)
    """,
    re.VERBOSE,
)
_EXTENSION_ID_RE = re.compile(
    r"""\bextensionId\s*:\s*(?:"([^"\\]+)"|'([^'\\]+)'|`([^`$\\]+)`)"""
)
_PROXY_PREFIXES_OBJ_RE = re.compile(
    r"""\bEXTENSION_PROXY_PREFIXES\b(?:\s*:\s*[^=]+)?\s*=\s*\{([\s\S]*?)\}"""
)
_OBJ_KEY_RE = re.compile(
    r"""(?:^|[,{])\s*(?:"([^"\\]+)"|'([^'\\]+)'|([A-Za-z0-9_-]+))\s*:""",
    re.MULTILINE,
)
_PROXY_PREFIXES_ASSIGN_RE = re.compile(
    r"""\bEXTENSION_PROXY_PREFIXES(?:\[\s*(?:"([^"\\]+)"|'([^'\\]+)')\s*\]|\.([A-Za-z0-9_$-]+))\s*=(?!=)"""
)
_ES_BINDING = (
    r"(?:\*\s+as\s+[A-Za-z_$][\w$]*|\{[^}]*\}|"
    r"[A-Za-z_$][\w$]*(?:\s*,\s*(?:\*\s+as\s+[A-Za-z_$][\w$]*|\{[^}]*\}))?)"
)
_TS_IMPORT_RE = re.compile(
    rf"""
    (?<![.$\w])import\s+(?:type\s+)?{_ES_BINDING}\s+from\s+["']([^"']+)["']
    |(?<![.$\w])export\s+(?:type\s+)?(?:\*(?:\s+as\s+[A-Za-z_$][\w$]*)?|\{{[^}}]*\}})\s+from\s+["']([^"']+)["']
    |(?<![.$\w])import\s+["']([^"']+)["']
    """,
    re.VERBOSE,
)


def _ensure_composite_importable(repo_root: Path) -> None:
    if "hindsight_ext_composite.manifest" in sys.modules:
        return

    try:
        importlib.import_module("hindsight_ext_composite.manifest")
        return
    except ModuleNotFoundError:
        pass

    composite_pkg_dir = (
        repo_root / "extensions" / "hindsight-ext-composite" / "src" / "hindsight_ext_composite"
    )
    manifest_file = composite_pkg_dir / "manifest.py"
    if not manifest_file.is_file():
        return

    # Load manifest.py directly without executing __init__.py (which imports optional runtime deps).
    if "hindsight_ext_composite" not in sys.modules:
        pkg = types.ModuleType("hindsight_ext_composite")
        pkg.__path__ = [str(composite_pkg_dir)]
        sys.modules["hindsight_ext_composite"] = pkg

    spec = importlib.util.spec_from_file_location("hindsight_ext_composite.manifest", manifest_file)
    if spec and spec.loader:
        mod = importlib.util.module_from_spec(spec)
        sys.modules["hindsight_ext_composite.manifest"] = mod
        spec.loader.exec_module(mod)


def _find_module_file(module_name: str, search_paths: list[Path]) -> Path | None:
    rel_parts = module_name.split(".")
    for base in search_paths:
        py_file = base.joinpath(*rel_parts).with_suffix(".py")
        if py_file.is_file():
            return py_file
        pkg_init = base.joinpath(*rel_parts, "__init__.py")
        if pkg_init.is_file():
            return pkg_init
    return None


def _load_module_isolated(module_name: str, module_file: Path, search_paths: list[Path]) -> types.ModuleType:
    """Load target module via spec_from_file_location without executing parent __init__.py."""
    parts = module_name.split(".")
    created_stubs: list[str] = []
    for i in range(1, len(parts)):
        parent_name = ".".join(parts[:i])
        if parent_name in sys.modules:
            continue
        parent_dirs = [str(base.joinpath(*parts[:i])) for base in search_paths if base.joinpath(*parts[:i]).is_dir()]
        stub = types.ModuleType(parent_name)
        stub.__path__ = parent_dirs
        sys.modules[parent_name] = stub
        created_stubs.append(parent_name)

    spec = importlib.util.spec_from_file_location(module_name, module_file)
    if spec is None or spec.loader is None:
        raise ImportError(f"Could not create module spec for {module_file}")
    mod = importlib.util.module_from_spec(spec)
    was_present = module_name in sys.modules
    sys.modules[module_name] = mod
    try:
        spec.loader.exec_module(mod)
        return mod
    except BaseException:
        if not was_present:
            sys.modules.pop(module_name, None)
        for stub_name in reversed(created_stubs):
            sys.modules.pop(stub_name, None)
        raise


def _load_object_from_ref(ref: str, search_paths: list[Path]) -> object:
    if ":" not in ref:
        raise ValueError(f"Invalid entry point reference {ref!r}; expected 'module:attr'")
    module_name, attr_path = ref.split(":", 1)

    added: list[str] = []
    for path in search_paths:
        resolved = str(path)
        if resolved not in sys.path:
            sys.path.insert(0, resolved)
            added.append(resolved)
    try:
        module_file = _find_module_file(module_name, search_paths)
        if module_file is not None and module_file.name != "__init__.py":
            mod = _load_module_isolated(module_name, module_file, search_paths)
        else:
            mod = importlib.import_module(module_name)
        obj: object = mod
        for part in attr_path.split("."):
            obj = getattr(obj, part)
        return obj
    finally:
        for resolved in added:
            try:
                sys.path.remove(resolved)
            except ValueError:
                pass


def discover_repo_manifests(repo_root: Path) -> dict[str, object]:
    """Load ExtensionPackageManifest objects declared under extensions/*/pyproject.toml."""
    _ensure_composite_importable(repo_root)
    from hindsight_ext_composite.manifest import ExtensionPackageManifest

    manifests: dict[str, object] = {}
    extensions_dir = repo_root / "extensions"
    if not extensions_dir.is_dir():
        return manifests

    for pyproject_path in sorted(extensions_dir.glob("*/pyproject.toml")):
        pkg_dir = pyproject_path.parent
        data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
        ep_map = data.get("project", {}).get("entry-points", {}).get(ENTRY_POINT_GROUP, {})
        if not ep_map:
            continue
        if not isinstance(ep_map, Mapping):
            raise ValueError(f"{pyproject_path}: entry-points.{ENTRY_POINT_GROUP} must be a table")

        search_paths = [p for p in (pkg_dir / "src", pkg_dir) if p.is_dir()]
        for ep_name, ep_ref in sorted(ep_map.items()):
            obj = _load_object_from_ref(str(ep_ref), search_paths)
            if callable(obj) and not isinstance(obj, ExtensionPackageManifest):
                obj = obj()
            if not isinstance(obj, ExtensionPackageManifest):
                raise TypeError(
                    f"{pyproject_path}: entry point {ep_name!r} ({ep_ref}) is not an ExtensionPackageManifest"
                )
            if obj.id != ep_name:
                raise ValueError(
                    f"{pyproject_path}: entry point key {ep_name!r} mismatches manifest.id {obj.id!r}"
                )
            if obj.id in manifests:
                raise ValueError(f"Duplicate backend ExtensionPackageManifest id {obj.id!r}")
            manifests[obj.id] = obj
    return manifests


def _strip_ts_comments(source: str) -> str:
    return _COMMENT_OR_STR_RE.sub(lambda m: m.group("str") or "", source)


def _is_test_or_vendor_path(path: Path) -> bool:
    parts = set(path.parts)
    if "node_modules" in parts:
        return True
    name = path.name
    return ".test." in name or ".spec." in name


def _resolve_ts_import(specifier: str, current_file: Path, repo_root: Path, overlay_src: Path) -> Path | None:
    candidates: list[Path] = []
    if specifier.startswith("@/extensions/"):
        rel = specifier.removeprefix("@/extensions/")
        candidates.append(overlay_src / "extensions" / rel)
        # Support "@/extensions/<pkg>/..." mapped from extensions/<pkg>/ui/... during apply-overlay.
        pkg_parts = rel.split("/", 1)
        pkg_name = pkg_parts[0]
        rest = pkg_parts[1] if len(pkg_parts) > 1 else ""
        ui_root = repo_root / "extensions" / pkg_name / "ui"
        candidates.append(ui_root / rest if rest else ui_root)
    elif specifier.startswith("@/"):
        candidates.append(overlay_src / specifier.removeprefix("@/"))
    elif specifier.startswith("."):
        candidates.append((current_file.parent / specifier).resolve())
    else:
        return None

    for base in candidates:
        probe_paths = [base]
        if base.suffix not in (".ts", ".tsx"):
            probe_paths.extend((Path(f"{base}.ts"), Path(f"{base}.tsx")))
        probe_paths.extend((base / "index.ts", base / "index.tsx"))
        for resolved in probe_paths:
            if resolved.is_file() and not _is_test_or_vendor_path(resolved):
                return resolved
    return None


def _walk_ts_files(entry_file: Path, repo_root: Path, overlay_src: Path) -> list[tuple[Path, str]]:
    """Traverse local TS/TSX files reachable from ``entry_file``, returning ``(path, cleaned_source)``."""
    collected: list[tuple[Path, str]] = []
    visited: set[Path] = set()
    queue: list[Path] = [entry_file.resolve()]

    while queue:
        path = queue.pop(0)
        if path in visited or _is_test_or_vendor_path(path) or not path.is_file():
            continue
        visited.add(path)

        cleaned = _strip_ts_comments(path.read_text(encoding="utf-8"))
        collected.append((path, cleaned))

        for imp in _TS_IMPORT_RE.finditer(cleaned):
            specifier = imp.group(1) or imp.group(2) or imp.group(3)
            if not specifier:
                continue
            target = _resolve_ts_import(specifier, path, repo_root, overlay_src)
            if target is not None and target not in visited:
                queue.append(target)

    return collected


def _extract_extension_ids_from_sources(sources: list[tuple[Path, str]]) -> set[str]:
    found: set[str] = set()
    for _, cleaned in sources:
        for match in _EXTENSION_ID_RE.finditer(cleaned):
            ext_id = match.group(1) or match.group(2) or match.group(3)
            if ext_id:
                found.add(ext_id)
    return found


def _extract_proxy_prefix_ids(sources: list[tuple[Path, str]]) -> set[str]:
    found: set[str] = set()
    for _, cleaned in sources:
        for block in _PROXY_PREFIXES_OBJ_RE.finditer(cleaned):
            for key_match in _OBJ_KEY_RE.finditer(block.group(1)):
                ext_id = key_match.group(1) or key_match.group(2) or key_match.group(3)
                if ext_id:
                    found.add(ext_id)
        for assign in _PROXY_PREFIXES_ASSIGN_RE.finditer(cleaned):
            ext_id = assign.group(1) or assign.group(2) or assign.group(3)
            if ext_id:
                found.add(ext_id)
    return found


def extract_frontend_extension_ids(repo_root: Path, registry_path: Path | None = None) -> set[str]:
    """Extract UI extensionId values reachable from Control Plane registry.ts imports."""
    overlay_src = repo_root / "control-plane" / "overlay" / "src"
    reg_file = (registry_path or (overlay_src / "extensions" / "registry.ts")).resolve()
    if not reg_file.is_file():
        raise FileNotFoundError(f"Control Plane registry file not found: {reg_file}")

    sources = _walk_ts_files(reg_file, repo_root, overlay_src)
    return _extract_extension_ids_from_sources(sources)


def extract_non_ui_frontend_extension_ids(
    repo_root: Path,
    registry_path: Path | None = None,
) -> set[str]:
    """Extract extensionId values from middleware-registry.ts, token-resolvers.ts, and EXTENSION_PROXY_PREFIXES."""
    overlay_src = repo_root / "control-plane" / "overlay" / "src"
    ext_dir = overlay_src / "extensions"
    found: set[str] = set()

    reg_file = (registry_path or (ext_dir / "registry.ts")).resolve()
    if reg_file.is_file():
        found.update(_extract_proxy_prefix_ids(_walk_ts_files(reg_file, repo_root, overlay_src)))

    for filename in ("middleware-registry.ts", "token-resolvers.ts"):
        entry = (ext_dir / filename).resolve()
        if entry.is_file():
            found.update(
                _extract_extension_ids_from_sources(_walk_ts_files(entry, repo_root, overlay_src))
            )

    return found


def validate_manifest_consistency(
    manifests: Mapping[str, object],
    frontend_extension_ids: set[str],
    *,
    non_ui_extension_ids: set[str] | None = None,
) -> list[str]:
    """Return human-readable consistency errors; empty list means valid 1:1 alignment."""
    errors: list[str] = []
    backend_ui_ids = {pkg_id for pkg_id, m in manifests.items() if getattr(m, "has_ui", False)}

    for ext_id in sorted(frontend_extension_ids):
        if ext_id not in manifests:
            errors.append(
                f"Frontend registry references extensionId={ext_id!r}, "
                "but no matching backend ExtensionPackageManifest was found."
            )
        elif not getattr(manifests[ext_id], "has_ui", False):
            errors.append(
                f"Frontend registry references extensionId={ext_id!r}, "
                "but its backend ExtensionPackageManifest declares has_ui=False."
            )

    for pkg_id in sorted(backend_ui_ids):
        if pkg_id not in frontend_extension_ids:
            errors.append(
                f"Backend package {pkg_id!r} declares has_ui=True, "
                "but no matching extensionId entry was found in Control Plane registry.ts."
            )

    for ext_id in sorted(non_ui_extension_ids or ()):
        if ext_id not in manifests:
            errors.append(
                f"Control Plane non-UI registry references extensionId={ext_id!r}, "
                "but no matching backend ExtensionPackageManifest was found."
            )

    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="Path to oh-my-hindsight repository root",
    )
    parser.add_argument(
        "--registry",
        type=Path,
        default=None,
        help="Optional explicit path to Control Plane registry.ts",
    )
    parser.add_argument(
        "--from-installed",
        action="store_true",
        help="Discover backend ExtensionPackageManifests from installed Python entry_points instead of repo source",
    )
    args = parser.parse_args(argv)
    repo_root = args.repo_root.resolve()

    if args.from_installed:
        _ensure_composite_importable(repo_root)
        from hindsight_ext_composite.manifest import discover_manifests

        manifests: Mapping[str, object] = discover_manifests()
    else:
        manifests = discover_repo_manifests(repo_root)

    frontend_ids = extract_frontend_extension_ids(repo_root, registry_path=args.registry)
    non_ui_ids = extract_non_ui_frontend_extension_ids(repo_root, registry_path=args.registry)
    errors = validate_manifest_consistency(
        manifests,
        frontend_ids,
        non_ui_extension_ids=non_ui_ids,
    )

    if errors:
        print("[FAIL] Extension manifest consistency check failed:", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        f"[PASS] Extension manifest consistency verified "
        f"({len(frontend_ids)} UI extension(s), {len(non_ui_ids)} non-UI CP hook(s), "
        f"{len(manifests)} backend manifest(s))."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
