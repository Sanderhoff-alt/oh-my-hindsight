"""Unit tests for scripts/check-extension-manifests.py."""

from __future__ import annotations

import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT_PATH = Path(__file__).resolve().parent / "check-extension-manifests.py"
SPEC = importlib.util.spec_from_file_location("check_extension_manifests", SCRIPT_PATH)
assert SPEC and SPEC.loader
MOD = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = MOD
SPEC.loader.exec_module(MOD)


def _write_backend_ext(
    repo_root: Path,
    pkg_dir_name: str,
    pkg_id: str,
    *,
    has_ui: bool,
    callable_factory: bool = False,
    poison_init_with_missing_dep: bool = False,
) -> None:
    pkg_dir = repo_root / "extensions" / pkg_dir_name
    mod_name = f"dummy_ext_{pkg_id}"
    mod_dir = pkg_dir / "src" / mod_name
    mod_dir.mkdir(parents=True, exist_ok=True)

    init_body = "import nonexistent_runtime_dep_xyz\n" if poison_init_with_missing_dep else ""
    (mod_dir / "__init__.py").write_text(init_body, encoding="utf-8")

    if callable_factory:
        manifest_body = f"""
from hindsight_ext_composite.manifest import ExtensionPackageManifest

def get_manifest():
    return ExtensionPackageManifest(id={pkg_id!r}, has_ui={has_ui!r})
"""
        ep_target = f"{mod_name}.manifest:get_manifest"
    else:
        manifest_body = f"""
from hindsight_ext_composite.manifest import ExtensionPackageManifest

MANIFEST = ExtensionPackageManifest(id={pkg_id!r}, has_ui={has_ui!r})
"""
        ep_target = f"{mod_name}.manifest:MANIFEST"

    (mod_dir / "manifest.py").write_text(manifest_body.strip() + "\n", encoding="utf-8")
    (pkg_dir / "pyproject.toml").write_text(
        f"""
[project]
name = {pkg_dir_name!r}
version = "0.1.0"

[project.entry-points."oh_my_hindsight.extensions"]
{pkg_id} = {ep_target!r}
""".strip()
        + "\n",
        encoding="utf-8",
    )


def _write_registry(repo_root: Path, body: str) -> Path:
    reg = repo_root / "control-plane" / "overlay" / "src" / "extensions" / "registry.ts"
    reg.parent.mkdir(parents=True, exist_ok=True)
    reg.write_text(body, encoding="utf-8")
    return reg


def _write_ext_overlay_file(repo_root: Path, filename: str, body: str) -> Path:
    path = repo_root / "control-plane" / "overlay" / "src" / "extensions" / filename
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


class ManifestConsistencyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.actual_repo_root = Path(__file__).resolve().parent.parent

    def _symlink_composite(self, tmp_root: Path) -> None:
        (tmp_root / "extensions").mkdir(parents=True, exist_ok=True)
        composite_src = self.actual_repo_root / "extensions" / "hindsight-ext-composite"
        (tmp_root / "extensions" / "hindsight-ext-composite").symlink_to(composite_src)

    def test_current_repository_baseline_passes(self) -> None:
        self.assertEqual(MOD.main(["--repo-root", str(self.actual_repo_root)]), 0)

    def test_wired_extension_ui_isolated_manifest_and_callable_factory_pass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._symlink_composite(root)
            _write_backend_ext(
                root,
                "hindsight-ext-billing",
                "billing",
                has_ui=True,
                callable_factory=True,
                poison_init_with_missing_dep=True,
            )
            ui_dir = root / "extensions" / "hindsight-ext-billing" / "ui"
            ui_dir.mkdir(parents=True)
            (ui_dir / "billing.tabs.tsx").write_text(
                "export const BILLING_TABS = [{ id: 'ext-billing', extensionId: `billing` }];\n",
                encoding="utf-8",
            )
            _write_registry(
                root,
                """
// Comment with fake extensionId: "ignored-comment"
export const DUMMY_EXPORT = "from placeholder";
import { BILLING_TABS } from "@/extensions/hindsight-ext-billing/billing.tabs";
export const BANK_EXTENSION_TABS = [...BILLING_TABS];
export const GLOBAL_EXTENSION_PAGES = [];
""",
            )
            self.assertEqual(MOD.main(["--repo-root", str(root)]), 0)

    def test_unwired_extension_ui_folder_not_imported_by_registry_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._symlink_composite(root)
            _write_backend_ext(root, "hindsight-ext-billing", "billing", has_ui=True)
            ui_dir = root / "extensions" / "hindsight-ext-billing" / "ui"
            ui_dir.mkdir(parents=True)
            (ui_dir / "index.ts").write_text(
                "export const BILLING_TABS = [{ id: 'ext-billing', extensionId: 'billing' }];\n",
                encoding="utf-8",
            )
            # registry.ts forgets to import BILLING_TABS!
            _write_registry(root, "export const BANK_EXTENSION_TABS = [];\n")
            self.assertEqual(MOD.main(["--repo-root", str(root)]), 1)

    def test_missing_frontend_entry_when_backend_has_ui_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._symlink_composite(root)
            _write_backend_ext(root, "hindsight-ext-billing", "billing", has_ui=True)
            _write_registry(root, "export const BANK_EXTENSION_TABS = [];\n")
            manifests = MOD.discover_repo_manifests(root)
            frontend_ids = MOD.extract_frontend_extension_ids(root)
            errors = MOD.validate_manifest_consistency(manifests, frontend_ids)
            self.assertEqual(len(errors), 1)
            self.assertIn("has_ui=True", errors[0])
            self.assertEqual(MOD.main(["--repo-root", str(root)]), 1)

    def test_orphan_frontend_entry_without_backend_manifest_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._symlink_composite(root)
            _write_registry(
                root,
                """
export const GLOBAL_EXTENSION_PAGES = [
  { slug: "audit", extensionId: "audit" }
];
""",
            )
            self.assertEqual(MOD.main(["--repo-root", str(root)]), 1)

    def test_frontend_entry_referencing_backend_with_has_ui_false_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._symlink_composite(root)
            _write_backend_ext(root, "hindsight-ext-quota", "quota", has_ui=False)
            _write_registry(
                root,
                """
export const BANK_EXTENSION_TABS = [
  { id: "ext-quota", extensionId: "quota" }
];
""",
            )
            self.assertEqual(MOD.main(["--repo-root", str(root)]), 1)

    def test_non_ui_middleware_token_resolver_and_proxy_prefixes_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._symlink_composite(root)
            _write_backend_ext(root, "hindsight-ext-auth", "oidc-auth", has_ui=False)
            _write_registry(
                root,
                """
export const BANK_EXTENSION_TABS = [];
export const GLOBAL_EXTENSION_PAGES = [];
export const EXTENSION_PROXY_PREFIXES: Record<string, string[]> = {
  "oidc-auth": ["auth"]
};
""",
            )
            _write_ext_overlay_file(
                root,
                "middleware-registry.ts",
                """
export const EXTENSION_MIDDLEWARES = [
  { extensionId: "oidc-auth", handler: async () => null }
];
""",
            )
            _write_ext_overlay_file(
                root,
                "token-resolvers.ts",
                """
export const DATAPLANE_TOKEN_RESOLVERS = [
  { extensionId: "oidc-auth", resolver: async () => undefined }
];
""",
            )
            self.assertEqual(MOD.main(["--repo-root", str(root)]), 0)

            # Unknown extensionId in middleware-registry.ts -> fails
            _write_ext_overlay_file(
                root,
                "middleware-registry.ts",
                'export const EXTENSION_MIDDLEWARES = [{ extensionId: "ghost-mw", handler: async () => null }];\n',
            )
            self.assertEqual(MOD.main(["--repo-root", str(root)]), 1)

            # Fix middleware, break token-resolvers.ts -> fails
            _write_ext_overlay_file(root, "middleware-registry.ts", "export const EXTENSION_MIDDLEWARES = [];\n")
            _write_ext_overlay_file(
                root,
                "token-resolvers.ts",
                'export const DATAPLANE_TOKEN_RESOLVERS = [{ extensionId: "ghost-tr", resolver: async () => undefined }];\n',
            )
            self.assertEqual(MOD.main(["--repo-root", str(root)]), 1)

            # Fix token-resolvers, break EXTENSION_PROXY_PREFIXES -> fails (both annotated and unannotated)
            _write_ext_overlay_file(root, "token-resolvers.ts", "export const DATAPLANE_TOKEN_RESOLVERS = [];\n")
            _write_registry(
                root,
                """
export const EXTENSION_PROXY_PREFIXES: Record<string, string[]> = {};
EXTENSION_PROXY_PREFIXES["ghost-proxy"] = ["ghost"];
""",
            )
            self.assertEqual(MOD.main(["--repo-root", str(root)]), 1)

            _write_registry(
                root,
                """
export const EXTENSION_PROXY_PREFIXES = {
  "ghost-unannotated": ["ghost"],
};
""",
            )
            self.assertEqual(MOD.main(["--repo-root", str(root)]), 1)

            # Semicolonless side-effect import in middleware-registry.ts must still be traversed
            _write_registry(root, "export const EXTENSION_PROXY_PREFIXES = {};\n")
            _write_ext_overlay_file(
                root,
                "auth-side-effect.ts",
                'export const AUTH_MW = { extensionId: "ghost-side-effect" };\n',
            )
            _write_ext_overlay_file(
                root,
                "middleware-registry.ts",
                'import "./auth-side-effect"\nimport { isExtensionEnabled } from "./runtime-config"\nexport const X = isExtensionEnabled;\n',
            )
            self.assertEqual(MOD.main(["--repo-root", str(root)]), 1)


if __name__ == "__main__":
    unittest.main()
