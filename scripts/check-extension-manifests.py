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

_HYGIENE_SPEC = importlib.util.spec_from_file_location("_omh_hygiene", Path(__file__).resolve().with_name("check_extension_hygiene.py"))
assert _HYGIENE_SPEC and _HYGIENE_SPEC.loader
_hygiene = importlib.util.module_from_spec(_HYGIENE_SPEC)
_HYGIENE_SPEC.loader.exec_module(_hygiene)
TS_IMPORT_RE, strip_js_comments = _hygiene.TS_IMPORT_RE, _hygiene.strip_js_comments

ENTRY_POINT_GROUP = "oh_my_hindsight.extensions"

_EXTENSION_ID_RE = re.compile(r"""\bextensionId\s*:\s*(?:"([^"\\]+)"|'([^'\\]+)'|`([^`$\\]+)`)""")
_PROXY_PREFIXES_OBJ_RE = re.compile(r"""\bEXTENSION_PROXY_PREFIXES\b(?:\s*:\s*[^=]+)?\s*=\s*\{([\s\S]*?)\}""")
_OBJ_KEY_RE = re.compile(r"""(?:^|[,{])\s*(?:"([^"\\]+)"|'([^'\\]+)'|([A-Za-z0-9_-]+))\s*:""", re.MULTILINE)
_PROXY_PREFIXES_ASSIGN_RE = re.compile(
    r"""\bEXTENSION_PROXY_PREFIXES(?:\[\s*(?:"([^"\\]+)"|'([^'\\]+)')\s*\]|\.([A-Za-z0-9_$-]+))\s*=(?!=)"""
)


def _load_object_from_ref(ref: str, search_paths: list[Path]) -> object:
    """Load ``module:attr`` isolating leaf modules so parent ``__init__.py`` runtime deps are not triggered."""
    if ":" not in ref:
        raise ValueError(f"Invalid entry point reference {ref!r}; expected 'module:attr'")
    module_name, attr_path = ref.split(":", 1)
    parts = module_name.split(".")
    module_file = next(
        (c for b in search_paths for c in (b.joinpath(*parts).with_suffix(".py"), b.joinpath(*parts, "__init__.py")) if c.is_file()),
        None,
    )
    added = [str(p) for p in search_paths if str(p) not in sys.path]
    for p in added:
        sys.path.insert(0, p)
    try:
        if module_file is not None and module_file.name != "__init__.py":
            stubs: list[str] = []
            for i in range(1, len(parts)):
                parent = ".".join(parts[:i])
                if parent not in sys.modules:
                    stub = types.ModuleType(parent)
                    stub.__path__ = [str(b.joinpath(*parts[:i])) for b in search_paths if b.joinpath(*parts[:i]).is_dir()]
                    sys.modules[parent] = stub
                    stubs.append(parent)
            spec = importlib.util.spec_from_file_location(module_name, module_file)
            if spec is None or spec.loader is None:
                raise ImportError(f"Could not create module spec for {module_file}")
            mod = importlib.util.module_from_spec(spec)
            was_present = module_name in sys.modules
            sys.modules[module_name] = mod
            try:
                spec.loader.exec_module(mod)
            except BaseException:
                if not was_present:
                    sys.modules.pop(module_name, None)
                for stub_name in reversed(stubs):
                    sys.modules.pop(stub_name, None)
                raise
        else:
            mod = importlib.import_module(module_name)

        obj: object = mod
        for part in attr_path.split("."):
            obj = getattr(obj, part)
        return obj
    finally:
        for p in added:
            if p in sys.path:
                sys.path.remove(p)


def _ensure_composite_importable(repo_root: Path) -> None:
    if "hindsight_ext_composite.manifest" not in sys.modules:
        try:
            importlib.import_module("hindsight_ext_composite.manifest")
        except ModuleNotFoundError:
            src_root = repo_root / "extensions" / "hindsight-ext-composite" / "src"
            if (src_root / "hindsight_ext_composite" / "manifest.py").is_file():
                _load_object_from_ref("hindsight_ext_composite.manifest:ExtensionPackageManifest", [src_root])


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
        ep_map = tomllib.loads(pyproject_path.read_text("utf-8")).get("project", {}).get("entry-points", {}).get(ENTRY_POINT_GROUP, {})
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
                raise TypeError(f"{pyproject_path}: entry point {ep_name!r} ({ep_ref}) is not an ExtensionPackageManifest")
            if obj.id != ep_name:
                raise ValueError(f"{pyproject_path}: entry point key {ep_name!r} mismatches manifest.id {obj.id!r}")
            if obj.id in manifests:
                raise ValueError(f"Duplicate backend ExtensionPackageManifest id {obj.id!r}")
            manifests[obj.id] = obj
    return manifests


def _is_test_or_vendor_path(path: Path) -> bool:
    return "node_modules" in path.parts or ".test." in path.name or ".spec." in path.name


def _resolve_ts_import(specifier: str, current_file: Path, repo_root: Path, overlay_src: Path) -> Path | None:
    if specifier.startswith("@/extensions/"):
        rel = specifier.removeprefix("@/extensions/")
        pkg_name, _, rest = rel.partition("/")
        ui_root = repo_root / "extensions" / pkg_name / "ui"
        candidates = [overlay_src / "extensions" / rel, ui_root / rest if rest else ui_root]
    elif specifier.startswith("@/"):
        candidates = [overlay_src / specifier.removeprefix("@/")]
    elif specifier.startswith("."):
        candidates = [(current_file.parent / specifier).resolve()]
    else:
        return None

    for base in candidates:
        probes = [base, *( () if base.suffix in (".ts", ".tsx") else (Path(f"{base}.ts"), Path(f"{base}.tsx")) ), base / "index.ts", base / "index.tsx"]
        for resolved in probes:
            if resolved.is_file() and not _is_test_or_vendor_path(resolved):
                return resolved
    return None


def _walk_ts_files(entry_file: Path, repo_root: Path, overlay_src: Path) -> list[str]:
    collected, visited, queue = [], set(), [entry_file.resolve()]
    while queue:
        path = queue.pop(0)
        if path in visited or _is_test_or_vendor_path(path) or not path.is_file():
            continue
        visited.add(path)
        cleaned = strip_js_comments(path.read_text(encoding="utf-8"))
        collected.append(cleaned)
        for imp in TS_IMPORT_RE.finditer(cleaned):
            specifier = next((g for g in imp.groups() if g is not None), None)
            if specifier and (target := _resolve_ts_import(specifier, path, repo_root, overlay_src)) is not None and target not in visited:
                queue.append(target)
    return collected


def _first_group(matches: object) -> set[str]:
    return {next(g for g in m.groups() if g is not None) for m in matches if any(m.groups())}  # type: ignore[union-attr]


def extract_frontend_extension_ids(repo_root: Path, registry_path: Path | None = None) -> set[str]:
    """Extract UI extensionId values reachable from Control Plane registry.ts imports."""
    overlay_src = repo_root / "control-plane" / "overlay" / "src"
    reg_file = (registry_path or (overlay_src / "extensions" / "registry.ts")).resolve()
    if not reg_file.is_file():
        raise FileNotFoundError(f"Control Plane registry file not found: {reg_file}")
    return {ext_id for src in _walk_ts_files(reg_file, repo_root, overlay_src) for ext_id in _first_group(_EXTENSION_ID_RE.finditer(src))}


def extract_non_ui_frontend_extension_ids(repo_root: Path, registry_path: Path | None = None) -> set[str]:
    """Extract extensionId values from middleware-registry.ts, token-resolvers.ts, and EXTENSION_PROXY_PREFIXES."""
    overlay_src = repo_root / "control-plane" / "overlay" / "src"
    ext_dir = overlay_src / "extensions"
    found: set[str] = set()

    if (reg_file := (registry_path or (ext_dir / "registry.ts")).resolve()).is_file():
        for src in _walk_ts_files(reg_file, repo_root, overlay_src):
            for block in _PROXY_PREFIXES_OBJ_RE.finditer(src):
                found.update(_first_group(_OBJ_KEY_RE.finditer(block.group(1))))
            found.update(_first_group(_PROXY_PREFIXES_ASSIGN_RE.finditer(src)))

    for filename in ("middleware-registry.ts", "token-resolvers.ts"):
        if (entry := (ext_dir / filename).resolve()).is_file():
            for src in _walk_ts_files(entry, repo_root, overlay_src):
                found.update(_first_group(_EXTENSION_ID_RE.finditer(src)))
    return found


def validate_manifest_consistency(
    manifests: Mapping[str, object], frontend_extension_ids: set[str], *, non_ui_extension_ids: set[str] | None = None
) -> list[str]:
    """Return human-readable consistency errors; empty list means valid 1:1 alignment."""
    errors: list[str] = []
    for ext_id in sorted(frontend_extension_ids):
        if ext_id not in manifests:
            errors.append(f"Frontend registry references extensionId={ext_id!r}, but no matching backend ExtensionPackageManifest was found.")
        elif not getattr(manifests[ext_id], "has_ui", False):
            errors.append(f"Frontend registry references extensionId={ext_id!r}, but its backend ExtensionPackageManifest declares has_ui=False.")
    errors.extend(
        f"Backend package {pkg_id!r} declares has_ui=True, but no matching extensionId entry was found in Control Plane registry.ts."
        for pkg_id, m in sorted(manifests.items()) if getattr(m, "has_ui", False) and pkg_id not in frontend_extension_ids
    )
    errors.extend(
        f"Control Plane non-UI registry references extensionId={ext_id!r}, but no matching backend ExtensionPackageManifest was found."
        for ext_id in sorted(non_ui_extension_ids or ()) if ext_id not in manifests
    )
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parent.parent)
    parser.add_argument("--registry", type=Path, default=None)
    parser.add_argument("--from-installed", action="store_true")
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
    if errors := validate_manifest_consistency(manifests, frontend_ids, non_ui_extension_ids=non_ui_ids):
        print("[FAIL] Extension manifest consistency check failed:", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        f"[PASS] Extension manifest consistency verified "
        f"({len(frontend_ids)} UI extension(s), {len(non_ui_ids)} non-UI CP hook(s), {len(manifests)} backend manifest(s))."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
