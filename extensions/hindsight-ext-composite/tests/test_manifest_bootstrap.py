"""Unit tests for ExtensionPackageManifest discovery and omh-bootstrap validation/expansion."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from hindsight_ext_composite.bootstrap import (
    BRIDGE_HTTP_CLASS,
    BootstrapError,
    main as bootstrap_main,
    prepare_environment,
    resolve_bootstrap_env,
)
from hindsight_ext_composite.manifest import (
    ENTRY_POINT_GROUP,
    ExtensionPackageManifest,
    ManifestError,
    discover_manifests,
)


def _sample_manifests() -> dict[str, ExtensionPackageManifest]:
    return {
        "auth": ExtensionPackageManifest(
            id="auth",
            extensions={
                "tenant": "ext_auth:TenantExt",
                "operation_validator": "ext_auth:AuthValidator",
                "http": "ext_auth:AuthHttp",
            },
            required_envs=("EXT_AUTH_SECRET",),
            has_ui=True,
        ),
        "billing": ExtensionPackageManifest(
            id="billing",
            requires=("auth",),
            extensions={
                "operation_validator": "ext_billing:BillingValidator",
                "http": "ext_billing:BillingHttp",
                "model_call": "ext_billing:BillingModelCall",
            },
            required_envs=("EXT_BILLING_PLAN",),
            has_ui=True,
        ),
        "audit": ExtensionPackageManifest(
            id="audit",
            extensions={
                "model_call": "ext_audit:AuditModelCall",
                "memory_defense": "ext_audit:AuditDefense",
                "mcp": "ext_audit:AuditMCP",
            },
        ),
        "alt_tenant": ExtensionPackageManifest(
            id="alt_tenant",
            extensions={"tenant": "ext_alt:OtherTenant"},
        ),
        "alt_memories": ExtensionPackageManifest(
            id="alt_memories",
            extensions={"memories": "ext_mem1:Mem1"},
        ),
        "alt_memories_2": ExtensionPackageManifest(
            id="alt_memories_2",
            extensions={"memories": "ext_mem2:Mem2"},
        ),
    }


def test_manifest_validation_rejects_bad_inputs() -> None:
    with pytest.raises(ManifestError, match="Invalid package id"):
        ExtensionPackageManifest(id="bad id!")

    with pytest.raises(ManifestError, match="unknown extension point"):
        ExtensionPackageManifest(id="good", extensions={"bogus": "mod:Cls"})

    with pytest.raises(ManifestError, match="module.path:attr"):
        ExtensionPackageManifest(id="good", extensions={"http": "not_a_class_path"})

    with pytest.raises(ManifestError, match="duplicate extension point"):
        ExtensionPackageManifest(id="good", extensions={"http": "a:B", "HTTP": "c:D"})

    with pytest.raises(ManifestError, match="migration_versions"):
        ExtensionPackageManifest(id="good", migration_versions="bad_ref")

    with pytest.raises(ManifestError, match="cannot combine migration_hook"):
        ExtensionPackageManifest(
            id="good",
            migration_versions="a:DIRS",
            migration_hook="a:migrate",
        )

    m_mig = ExtensionPackageManifest(
        id="good",
        migration_versions="pkg.migrations:VERSIONS",
        migration_schema="ext_good",
    )
    assert m_mig.has_migrations is True
    assert m_mig.migration_schema == "ext_good"


def test_discover_manifests_supports_instances_callables_and_rejects_duplicates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    m1 = ExtensionPackageManifest(id="pkg_one", extensions={"http": "p1:Http"})
    m2 = ExtensionPackageManifest(id="pkg_two", extensions={"mcp": "p2:MCP"})

    class _FakeEP:
        def __init__(self, name: str, value: str, obj) -> None:
            self.name = name
            self.value = value
            self._obj = obj

        def load(self):
            return self._obj

    fake_eps = [
        _FakeEP("pkg_two", "p2:get_manifest", lambda: m2),
        _FakeEP("pkg_one", "p1:MANIFEST", m1),
    ]
    monkeypatch.setattr(
        "hindsight_ext_composite.manifest.entry_points",
        lambda group: fake_eps if group == ENTRY_POINT_GROUP else [],
    )

    discovered = discover_manifests()
    assert list(discovered.keys()) == ["pkg_one", "pkg_two"]
    assert discovered["pkg_two"] == m2

    dup_eps = [_FakeEP("a", "p1:m", m1), _FakeEP("b", "p1:m2", m1)]
    monkeypatch.setattr("hindsight_ext_composite.manifest.entry_points", lambda group: dup_eps)
    with pytest.raises(ManifestError, match="Duplicate extension package manifest id 'pkg_one'"):
        discover_manifests()


def test_bootstrap_zero_one_and_multi_expansion_with_dependency_order() -> None:
    manifests = _sample_manifests()

    # 0 enabled -> passthrough untouched
    env0, active0 = resolve_bootstrap_env({"HINDSIGHT_API_HTTP_EXTENSION": "custom:Http"}, manifests)
    assert active0 == []
    assert env0["HINDSIGHT_API_HTTP_EXTENSION"] == "custom:Http"

    # Pure http-only package without migrations or validator/defense -> direct class (no bridge)
    pure_http = {
        "webhook": ExtensionPackageManifest(id="webhook", extensions={"http": "ext_wh:WebhookHttp"})
    }
    env_pure, _ = resolve_bootstrap_env({"OMH_ENABLED_EXTENSIONS": "webhook"}, pure_http)
    assert env_pure["HINDSIGHT_API_HTTP_EXTENSION"] == "ext_wh:WebhookHttp"
    assert "HINDSIGHT_API_HTTP_TARGETS" not in env_pure

    # Package with operation_validator + http -> bridge prepended to CompositeHttpExtension
    env1, active1 = resolve_bootstrap_env(
        {"OMH_ENABLED_EXTENSIONS": "auth", "EXT_AUTH_SECRET": "s3cr3t"},
        manifests,
    )
    assert [m.id for m in active1] == ["auth"]
    assert env1["HINDSIGHT_API_TENANT_EXTENSION"] == "ext_auth:TenantExt"
    assert env1["HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION"] == "ext_auth:AuthValidator"
    assert env1["HINDSIGHT_API_HTTP_EXTENSION"] == "hindsight_ext_composite:CompositeHttpExtension"
    assert env1["HINDSIGHT_API_HTTP_TARGETS"] == f"{BRIDGE_HTTP_CLASS},ext_auth:AuthHttp"

    # Package with operation_validator only (no http declared) -> standalone lifecycle bridge
    val_only = {
        "quota": ExtensionPackageManifest(
            id="quota",
            extensions={"operation_validator": "ext_quota:QuotaValidator"},
            migration_versions="ext_quota.migrations:VERSIONS",
        )
    }
    env_val, _ = resolve_bootstrap_env({"OMH_ENABLED_EXTENSIONS": "quota"}, val_only)
    assert env_val["HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION"] == "ext_quota:QuotaValidator"
    assert env_val["HINDSIGHT_API_HTTP_EXTENSION"] == BRIDGE_HTTP_CLASS
    assert "HINDSIGHT_API_HTTP_TARGETS" not in env_val

    # Multiple enabled, billing declared before auth -> dependency order puts auth before billing!
    env2, active2 = resolve_bootstrap_env(
        {
            "OMH_ENABLED_EXTENSIONS": "billing, auth, audit",
            "EXT_AUTH_SECRET": "s3cr3t",
            "EXT_BILLING_PLAN": "pro",
        },
        manifests,
    )
    assert [m.id for m in active2] == ["auth", "billing", "audit"]
    assert env2["HINDSIGHT_API_TENANT_EXTENSION"] == "ext_auth:TenantExt"
    assert (
        env2["HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION"]
        == "hindsight_ext_composite:CompositeOperationValidator"
    )
    assert env2["HINDSIGHT_API_OPERATION_VALIDATOR_TARGETS"] == "ext_auth:AuthValidator,ext_billing:BillingValidator"
    assert env2["HINDSIGHT_API_HTTP_EXTENSION"] == "hindsight_ext_composite:CompositeHttpExtension"
    assert env2["HINDSIGHT_API_HTTP_TARGETS"] == f"{BRIDGE_HTTP_CLASS},ext_auth:AuthHttp,ext_billing:BillingHttp"
    assert env2["HINDSIGHT_API_MODEL_CALL_EXTENSION"] == "hindsight_ext_composite:CompositeModelCallExtension"
    assert env2["HINDSIGHT_API_MODEL_CALL_TARGETS"] == "ext_billing:BillingModelCall,ext_audit:AuditModelCall"
    assert env2["HINDSIGHT_API_MEMORY_DEFENSE_EXTENSION"] == "ext_audit:AuditDefense"
    assert env2["HINDSIGHT_API_MCP_EXTENSION"] == "ext_audit:AuditMCP"


def test_bootstrap_validation_failures() -> None:
    manifests = _sample_manifests()

    # Missing package
    with pytest.raises(BootstrapError, match="Unknown extension package.*nonexistent"):
        resolve_bootstrap_env({"OMH_ENABLED_EXTENSIONS": "nonexistent"}, manifests)

    # Unsatisfied dependency (billing requires auth)
    with pytest.raises(BootstrapError, match="'billing' requires 'auth'"):
        resolve_bootstrap_env(
            {"OMH_ENABLED_EXTENSIONS": "billing", "EXT_BILLING_PLAN": "pro"},
            manifests,
        )

    # Missing required_envs
    with pytest.raises(BootstrapError, match="EXT_AUTH_SECRET"):
        resolve_bootstrap_env({"OMH_ENABLED_EXTENSIONS": "auth"}, manifests)

    # Exclusive TenantExtension conflict
    with pytest.raises(BootstrapError, match="Exclusive extension point 'tenant'"):
        resolve_bootstrap_env(
            {"OMH_ENABLED_EXTENSIONS": "auth,alt_tenant", "EXT_AUTH_SECRET": "ok"},
            manifests,
        )

    # Exclusive MemoriesExtension conflict
    with pytest.raises(BootstrapError, match="Exclusive extension point 'memories'"):
        resolve_bootstrap_env({"OMH_ENABLED_EXTENSIONS": "alt_memories,alt_memories_2"}, manifests)

    # Manual HINDSIGHT_API_*_EXTENSION override conflict in .env or env
    with pytest.raises(BootstrapError, match="Conflicting configuration in .env"):
        resolve_bootstrap_env(
            {"OMH_ENABLED_EXTENSIONS": "audit"},
            manifests,
            dotenv_map={"HINDSIGHT_API_HTTP_EXTENSION": "manual:Http"},
        )

    with pytest.raises(BootstrapError, match="Conflicting environment variables"):
        resolve_bootstrap_env(
            {"OMH_ENABLED_EXTENSIONS": "audit", "HINDSIGHT_API_MCP_EXTENSION": "manual:MCP"},
            manifests,
        )

    # Cyclic dependency check
    cycle_manifests = {
        "x": ExtensionPackageManifest(id="x", requires=("y",)),
        "y": ExtensionPackageManifest(id="y", requires=("x",)),
    }
    with pytest.raises(BootstrapError, match="Cyclic package dependency"):
        resolve_bootstrap_env({"OMH_ENABLED_EXTENSIONS": "x,y"}, cycle_manifests)


def test_bootstrap_dotenv_loading_and_exec(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifests = _sample_manifests()
    env_file = tmp_path / ".env"
    env_file.write_text("OMH_ENABLED_EXTENSIONS=auth\nEXT_AUTH_SECRET=from-dotenv\n", encoding="utf-8")

    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("OMH_ENABLED_EXTENSIONS", raising=False)
    monkeypatch.delenv("EXT_AUTH_SECRET", raising=False)

    resolved, active = prepare_environment(manifests=manifests, dotenv_path=env_file)
    assert [m.id for m in active] == ["auth"]
    assert resolved["HINDSIGHT_API_HTTP_EXTENSION"] == "hindsight_ext_composite:CompositeHttpExtension"
    assert resolved["HINDSIGHT_API_HTTP_TARGETS"] == f"{BRIDGE_HTTP_CLASS},ext_auth:AuthHttp"

    # Also fail fast when .env mixes OMH_ENABLED_EXTENSIONS with HINDSIGHT_API_*_EXTENSION
    bad_env = tmp_path / ".env.bad"
    bad_env.write_text(
        "OMH_ENABLED_EXTENSIONS=audit\nHINDSIGHT_API_HTTP_EXTENSION=rogue:Http\n",
        encoding="utf-8",
    )
    with pytest.raises(BootstrapError, match="Conflicting configuration in .env"):
        prepare_environment(manifests=manifests, dotenv_path=bad_env)


def test_bootstrap_cli_execvpe_and_subprocess_e2e(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifests = {
        "alpha": ExtensionPackageManifest(
            id="alpha",
            extensions={"http": "pkg_a:Http"},
            required_envs=("EXT_ALPHA_KEY",),
        )
    }
    monkeypatch.setattr("hindsight_ext_composite.bootstrap.discover_manifests", lambda: manifests)
    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "alpha")
    monkeypatch.setenv("EXT_ALPHA_KEY", "secret")

    exec_calls: list[tuple[str, list[str], dict[str, str]]] = []
    monkeypatch.setattr(
        os,
        "execvpe",
        lambda file, argv, env: exec_calls.append((file, list(argv), dict(env))),
    )

    rc = bootstrap_main(["--", "hindsight-api", "--port", "9000"])
    assert rc == 0
    assert len(exec_calls) == 1
    cmd, argv, passed_env = exec_calls[0]
    assert cmd == "hindsight-api"
    assert argv == ["hindsight-api", "--port", "9000"]
    assert passed_env["HINDSIGHT_API_HTTP_EXTENSION"] == "pkg_a:Http"

    # Subprocess smoke test running `omh-bootstrap` as a real CLI command (0-extension passthrough)
    clean_env = {k: v for k, v in os.environ.items() if k != "OMH_ENABLED_EXTENSIONS"}
    proc = subprocess.run(
        [sys.executable, "-m", "hindsight_ext_composite.bootstrap", "--", sys.executable, "-c", "print('ok')"],
        cwd=tmp_path,
        env=clean_env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert proc.stdout.strip() == "ok"


def test_manifest_file_parsers_validation_and_bridge_injection() -> None:
    manifest = ExtensionPackageManifest(
        id="voice",
        file_parsers=("voice_memory.parser:create_parser", "voice_memory.parser:create_parser"),
    )
    assert manifest.file_parsers == ("voice_memory.parser:create_parser",)

    with pytest.raises(ManifestError, match="file_parsers must be a sequence"):
        ExtensionPackageManifest(id="voice", file_parsers="voice_memory.parser:create_parser")  # type: ignore[arg-type]

    with pytest.raises(ManifestError, match="module.path:attr"):
        ExtensionPackageManifest(id="voice", file_parsers=("invalid_ref",))

    # Standalone file_parsers-only manifest injects OmhLifecycleBridgeHttpExtension.
    resolved_only, _ = resolve_bootstrap_env(
        {"OMH_ENABLED_EXTENSIONS": "voice"},
        {"voice": manifest},
    )
    assert resolved_only["HINDSIGHT_API_HTTP_EXTENSION"] == BRIDGE_HTTP_CLASS
    assert "HINDSIGHT_API_HTTP_TARGETS" not in resolved_only

    # file_parsers + http manifest composes bridge ahead of the extension HttpExtension.
    with_http = {
        "voice": ExtensionPackageManifest(
            id="voice",
            extensions={"http": "voice_memory:VoiceHttp"},
            file_parsers=("voice_memory.parser:create_parser",),
        )
    }
    resolved_http, _ = resolve_bootstrap_env({"OMH_ENABLED_EXTENSIONS": "voice"}, with_http)
    assert resolved_http["HINDSIGHT_API_HTTP_EXTENSION"] == "hindsight_ext_composite:CompositeHttpExtension"
    assert resolved_http["HINDSIGHT_API_HTTP_TARGETS"] == f"{BRIDGE_HTTP_CLASS},voice_memory:VoiceHttp"

