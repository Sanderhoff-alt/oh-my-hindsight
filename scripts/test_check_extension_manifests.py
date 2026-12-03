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


def _write_tree(root: Path, files: dict[str, str]) -> None:
    for rel_path, content in files.items():
        path = root / rel_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")


def _write_backend_ext(
    repo_root: Path,
    pkg_dir_name: str,
    pkg_id: str,
    *,
    has_ui: bool,
    callable_factory: bool = False,
    poison_init_with_missing_dep: bool = False,
) -> None:
    mod_name = f"dummy_ext_{pkg_id}"
    base = f"extensions/{pkg_dir_name}"
    if callable_factory:
        manifest_body = f"from hindsight_ext_composite.manifest import ExtensionPackageManifest\ndef get_manifest():\n    return ExtensionPackageManifest(id={pkg_id!r}, has_ui={has_ui!r})\n"
        ep_target = f"{mod_name}.manifest:get_manifest"
    else:
        manifest_body = f"from hindsight_ext_composite.manifest import ExtensionPackageManifest\nMANIFEST = ExtensionPackageManifest(id={pkg_id!r}, has_ui={has_ui!r})\n"
        ep_target = f"{mod_name}.manifest:MANIFEST"
    _write_tree(
        repo_root,
        {
            f"{base}/src/{mod_name}/__init__.py": "import nonexistent_runtime_dep_xyz\n" if poison_init_with_missing_dep else "",
            f"{base}/src/{mod_name}/manifest.py": manifest_body,
            f"{base}/pyproject.toml": (
                f'[project]\nname = {pkg_dir_name!r}\nversion = "0.1.0"\n\n'
                f'[project.entry-points."oh_my_hindsight.extensions"]\n{pkg_id} = {ep_target!r}\n'
            ),
        },
    )


class ManifestConsistencyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.actual_repo_root = Path(__file__).resolve().parent.parent

    def _new_repo(self) -> tuple[tempfile.TemporaryDirectory[str], Path]:
        tmp = tempfile.TemporaryDirectory()
        root = Path(tmp.name)
        (root / "extensions").mkdir(parents=True, exist_ok=True)
        (root / "extensions" / "hindsight-ext-composite").symlink_to(
            self.actual_repo_root / "extensions" / "hindsight-ext-composite"
        )
        return tmp, root

    def test_current_repository_baseline_passes(self) -> None:
        self.assertEqual(MOD.main(["--repo-root", str(self.actual_repo_root)]), 0)

    def test_wired_extension_ui_isolated_manifest_and_callable_factory_pass(self) -> None:
        tmp, root = self._new_repo()
        self.addCleanup(tmp.cleanup)
        _write_backend_ext(root, "hindsight-ext-billing", "billing", has_ui=True, callable_factory=True, poison_init_with_missing_dep=True)
        _write_tree(
            root,
            {
                "extensions/hindsight-ext-billing/ui/billing.tabs.tsx": (
                    "export const BILLING_TABS = [{ id: 'ext-billing', extensionId: `billing` }];\n"
                ),
                "control-plane/overlay/src/extensions/registry.ts": (
                    '// Comment with fake extensionId: "ignored-comment"\n'
                    'export const DUMMY_EXPORT = "from placeholder";\n'
                    'import { BILLING_TABS } from "@/extensions/hindsight-ext-billing/billing.tabs";\n'
                    "export const BANK_EXTENSION_TABS = [...BILLING_TABS];\n"
                    "export const GLOBAL_EXTENSION_PAGES = [];\n"
                ),
            },
        )
        self.assertEqual(MOD.main(["--repo-root", str(root)]), 0)

    def test_manifest_and_registry_mismatch_cases_fail(self) -> None:
        cases = [
            (
                "unwired_ui_folder",
                ("hindsight-ext-billing", "billing", True),
                {
                    "extensions/hindsight-ext-billing/ui/index.ts": "export const BILLING_TABS = [{ id: 'ext-billing', extensionId: 'billing' }];\n",
                    "control-plane/overlay/src/extensions/registry.ts": "export const BANK_EXTENSION_TABS = [];\n",
                },
                None,
            ),
            (
                "missing_frontend_entry_when_has_ui_true",
                ("hindsight-ext-billing", "billing", True),
                {"control-plane/overlay/src/extensions/registry.ts": "export const BANK_EXTENSION_TABS = [];\n"},
                "has_ui=True",
            ),
            (
                "orphan_frontend_entry_without_backend",
                None,
                {"control-plane/overlay/src/extensions/registry.ts": 'export const GLOBAL_EXTENSION_PAGES = [{ slug: "audit", extensionId: "audit" }];\n'},
                None,
            ),
            (
                "frontend_entry_referencing_has_ui_false",
                ("hindsight-ext-quota", "quota", False),
                {"control-plane/overlay/src/extensions/registry.ts": 'export const BANK_EXTENSION_TABS = [{ id: "ext-quota", extensionId: "quota" }];\n'},
                None,
            ),
        ]
        for label, backend_spec, files, err_substr in cases:
            with self.subTest(case=label):
                tmp, root = self._new_repo()
                try:
                    if backend_spec:
                        _write_backend_ext(root, backend_spec[0], backend_spec[1], has_ui=backend_spec[2])
                    _write_tree(root, files)
                    if err_substr:
                        errors = MOD.validate_manifest_consistency(
                            MOD.discover_repo_manifests(root), MOD.extract_frontend_extension_ids(root)
                        )
                        self.assertEqual(len(errors), 1)
                        self.assertIn(err_substr, errors[0])
                    self.assertEqual(MOD.main(["--repo-root", str(root)]), 1)
                finally:
                    tmp.cleanup()

    def test_non_ui_middleware_token_resolver_and_proxy_prefixes_validation(self) -> None:
        tmp, root = self._new_repo()
        self.addCleanup(tmp.cleanup)
        _write_backend_ext(root, "hindsight-ext-auth", "oidc-auth", has_ui=False)
        overlay = "control-plane/overlay/src/extensions"
        _write_tree(
            root,
            {
                f"{overlay}/registry.ts": (
                    "export const BANK_EXTENSION_TABS = [];\nexport const GLOBAL_EXTENSION_PAGES = [];\n"
                    'export const EXTENSION_PROXY_PREFIXES: Record<string, string[]> = { "oidc-auth": ["auth"] };\n'
                ),
                f"{overlay}/middleware-registry.ts": 'export const EXTENSION_MIDDLEWARES = [{ extensionId: "oidc-auth", handler: async () => null }];\n',
                f"{overlay}/token-resolvers.ts": 'export const DATAPLANE_TOKEN_RESOLVERS = [{ extensionId: "oidc-auth", resolver: async () => undefined }];\n',
            },
        )
        self.assertEqual(MOD.main(["--repo-root", str(root)]), 0)

        bad_mutations = [
            ("unknown_middleware_id", {f"{overlay}/middleware-registry.ts": 'export const EXTENSION_MIDDLEWARES = [{ extensionId: "ghost-mw", handler: async () => null }];\n'}),
            ("unknown_token_resolver_id", {
                f"{overlay}/middleware-registry.ts": "export const EXTENSION_MIDDLEWARES = [];\n",
                f"{overlay}/token-resolvers.ts": 'export const DATAPLANE_TOKEN_RESOLVERS = [{ extensionId: "ghost-tr", resolver: async () => undefined }];\n',
            }),
            ("annotated_proxy_prefix_mutation", {
                f"{overlay}/token-resolvers.ts": "export const DATAPLANE_TOKEN_RESOLVERS = [];\n",
                f"{overlay}/registry.ts": 'export const EXTENSION_PROXY_PREFIXES: Record<string, string[]> = {};\nEXTENSION_PROXY_PREFIXES["ghost-proxy"] = ["ghost"];\n',
            }),
            ("unannotated_proxy_prefix", {f"{overlay}/registry.ts": 'export const EXTENSION_PROXY_PREFIXES = { "ghost-unannotated": ["ghost"] };\n'}),
            ("semicolonless_side_effect_import", {
                f"{overlay}/registry.ts": "export const EXTENSION_PROXY_PREFIXES = {};\n",
                f"{overlay}/auth-side-effect.ts": 'export const AUTH_MW = { extensionId: "ghost-side-effect" };\n',
                f"{overlay}/middleware-registry.ts": 'import "./auth-side-effect"\nimport { isExtensionEnabled } from "./runtime-config"\nexport const X = isExtensionEnabled;\n',
            }),
        ]
        for label, updates in bad_mutations:
            with self.subTest(case=label):
                _write_tree(root, updates)
                self.assertEqual(MOD.main(["--repo-root", str(root)]), 1)


if __name__ == "__main__":
    unittest.main()
