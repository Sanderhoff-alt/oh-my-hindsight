"""Unit tests for ExtensionPackageManifest discovery and omh-bootstrap validation/expansion."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from hindsight_ext_composite.bootstrap import (
    BRIDGE_HTTP_CLASS, BootstrapError, main as bootstrap_main, prepare_environment, resolve_bootstrap_env,
)
from hindsight_ext_composite.manifest import (
    ENTRY_POINT_GROUP, ExtensionPackageManifest, ManifestError, discover_manifests,
)


def _sample_manifests() -> dict[str, ExtensionPackageManifest]:
    return {
        "auth": ExtensionPackageManifest(
            id="auth",
            extensions={"tenant": "ext_auth:TenantExt", "operation_validator": "ext_auth:AuthValidator", "http": "ext_auth:AuthHttp"},
            required_envs=("EXT_AUTH_SECRET",),
            has_ui=True,
        ),
        "billing": ExtensionPackageManifest(
            id="billing",
            requires=("auth",),
            extensions={"operation_validator": "ext_billing:BillingValidator", "http": "ext_billing:BillingHttp", "model_call": "ext_billing:BillingModelCall"},
            required_envs=("EXT_BILLING_PLAN",),
            has_ui=True,
        ),
        "audit": ExtensionPackageManifest(
            id="audit",
            extensions={"model_call": "ext_audit:AuditModelCall", "memory_defense": "ext_audit:AuditDefense", "mcp": "ext_audit:AuditMCP"},
        ),
        "alt_tenant": ExtensionPackageManifest(id="alt_tenant", extensions={"tenant": "ext_alt:OtherTenant"}),
        "alt_memories": ExtensionPackageManifest(id="alt_memories", extensions={"memories": "ext_mem1:Mem1"}),
        "alt_memories_2": ExtensionPackageManifest(id="alt_memories_2", extensions={"memories": "ext_mem2:Mem2"}),
    }


@pytest.mark.parametrize(
    ("kwargs", "pattern"),
    [
        ({"id": "bad id!"}, "Invalid package id"),
        ({"id": "good", "extensions": {"bogus": "mod:Cls"}}, "unknown extension point"),
        ({"id": "good", "extensions": {"http": "not_a_class_path"}}, "module.path:attr"),
        ({"id": "good", "extensions": {"http": "a:B", "HTTP": "c:D"}}, "duplicate extension point"),
        ({"id": "good", "migration_versions": "bad_ref"}, "migration_versions"),
        ({"id": "good", "migration_versions": "a:DIRS", "migration_hook": "a:migrate"}, "cannot combine migration_hook"),
        ({"id": "voice", "file_parsers": "voice_memory.parser:create_parser"}, "file_parsers must be a sequence"),
        ({"id": "voice", "file_parsers": ("invalid_ref",)}, "module.path:attr"),
    ],
)
def test_manifest_validation_rejects_bad_inputs(kwargs: dict[str, Any], pattern: str) -> None:
    with pytest.raises(ManifestError, match=pattern):
        ExtensionPackageManifest(**kwargs)


def test_discover_manifests_supports_instances_callables_and_rejects_duplicates(monkeypatch: pytest.MonkeyPatch) -> None:
    m_mig = ExtensionPackageManifest(id="good", migration_versions="pkg.migrations:VERSIONS", migration_schema="ext_good")
    assert m_mig.has_migrations is True and m_mig.migration_schema == "ext_good"
    m1 = ExtensionPackageManifest(id="pkg_one", extensions={"http": "p1:Http"})
    m2 = ExtensionPackageManifest(id="pkg_two", extensions={"mcp": "p2:MCP"})

    def _ep(name: str, value: str, obj: Any) -> Any:
        return SimpleNamespace(name=name, value=value, load=lambda: obj)

    monkeypatch.setattr(
        "hindsight_ext_composite.manifest.entry_points",
        lambda group: [_ep("pkg_two", "p2:get_manifest", lambda: m2), _ep("pkg_one", "p1:MANIFEST", m1)] if group == ENTRY_POINT_GROUP else [],
    )
    discovered = discover_manifests()
    assert list(discovered.keys()) == ["pkg_one", "pkg_two"] and discovered["pkg_two"] == m2

    monkeypatch.setattr("hindsight_ext_composite.manifest.entry_points", lambda group: [_ep("a", "p1:m", m1), _ep("b", "p1:m2", m1)])
    with pytest.raises(ManifestError, match="Duplicate extension package manifest id 'pkg_one'"):
        discover_manifests()


def test_bootstrap_zero_one_and_multi_expansion_with_dependency_order() -> None:
    manifests = _sample_manifests()

    env0, active0 = resolve_bootstrap_env({"HINDSIGHT_API_HTTP_EXTENSION": "custom:Http"}, manifests)
    assert active0 == [] and env0["HINDSIGHT_API_HTTP_EXTENSION"] == "custom:Http"

    env_pure, _ = resolve_bootstrap_env(
        {"OMH_ENABLED_EXTENSIONS": "webhook"}, {"webhook": ExtensionPackageManifest(id="webhook", extensions={"http": "ext_wh:WebhookHttp"})}
    )
    assert env_pure["HINDSIGHT_API_HTTP_EXTENSION"] == "ext_wh:WebhookHttp" and "HINDSIGHT_API_HTTP_TARGETS" not in env_pure

    env1, active1 = resolve_bootstrap_env({"OMH_ENABLED_EXTENSIONS": "auth", "EXT_AUTH_SECRET": "s3cr3t"}, manifests)
    assert [m.id for m in active1] == ["auth"]
    assert env1["HINDSIGHT_API_TENANT_EXTENSION"] == "ext_auth:TenantExt"
    assert env1["HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION"] == "ext_auth:AuthValidator"
    assert env1["HINDSIGHT_API_HTTP_EXTENSION"] == "hindsight_ext_composite:CompositeHttpExtension"
    assert env1["HINDSIGHT_API_HTTP_TARGETS"] == f"{BRIDGE_HTTP_CLASS},ext_auth:AuthHttp"

    env_val, _ = resolve_bootstrap_env(
        {"OMH_ENABLED_EXTENSIONS": "quota"},
        {"quota": ExtensionPackageManifest(id="quota", extensions={"operation_validator": "ext_quota:QuotaValidator"}, migration_versions="ext_quota.migrations:VERSIONS")},
    )
    assert env_val["HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION"] == "ext_quota:QuotaValidator"
    assert env_val["HINDSIGHT_API_HTTP_EXTENSION"] == BRIDGE_HTTP_CLASS and "HINDSIGHT_API_HTTP_TARGETS" not in env_val

    env2, active2 = resolve_bootstrap_env(
        {"OMH_ENABLED_EXTENSIONS": "billing, auth, audit", "EXT_AUTH_SECRET": "s3cr3t", "EXT_BILLING_PLAN": "pro"}, manifests
    )
    assert [m.id for m in active2] == ["auth", "billing", "audit"]
    assert env2["HINDSIGHT_API_TENANT_EXTENSION"] == "ext_auth:TenantExt"
    assert env2["HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION"] == "hindsight_ext_composite:CompositeOperationValidator"
    assert env2["HINDSIGHT_API_OPERATION_VALIDATOR_TARGETS"] == "ext_auth:AuthValidator,ext_billing:BillingValidator"
    assert env2["HINDSIGHT_API_HTTP_EXTENSION"] == "hindsight_ext_composite:CompositeHttpExtension"
    assert env2["HINDSIGHT_API_HTTP_TARGETS"] == f"{BRIDGE_HTTP_CLASS},ext_auth:AuthHttp,ext_billing:BillingHttp"
    assert env2["HINDSIGHT_API_MODEL_CALL_EXTENSION"] == "hindsight_ext_composite:CompositeModelCallExtension"
    assert env2["HINDSIGHT_API_MODEL_CALL_TARGETS"] == "ext_billing:BillingModelCall,ext_audit:AuditModelCall"
    assert env2["HINDSIGHT_API_MEMORY_DEFENSE_EXTENSION"] == "ext_audit:AuditDefense"
    assert env2["HINDSIGHT_API_MCP_EXTENSION"] == "ext_audit:AuditMCP"


@pytest.mark.parametrize(
    ("env", "dotenv_map", "use_cycle", "pattern"),
    [
        ({"OMH_ENABLED_EXTENSIONS": "nonexistent"}, None, False, "Unknown extension package.*nonexistent"),
        ({"OMH_ENABLED_EXTENSIONS": "billing", "EXT_BILLING_PLAN": "pro"}, None, False, "'billing' requires 'auth'"),
        ({"OMH_ENABLED_EXTENSIONS": "auth"}, None, False, "EXT_AUTH_SECRET"),
        ({"OMH_ENABLED_EXTENSIONS": "auth,alt_tenant", "EXT_AUTH_SECRET": "ok"}, None, False, "Exclusive extension point 'tenant'"),
        ({"OMH_ENABLED_EXTENSIONS": "alt_memories,alt_memories_2"}, None, False, "Exclusive extension point 'memories'"),
        ({"OMH_ENABLED_EXTENSIONS": "audit"}, {"HINDSIGHT_API_HTTP_EXTENSION": "manual:Http"}, False, "Conflicting configuration in .env"),
        ({"OMH_ENABLED_EXTENSIONS": "audit", "HINDSIGHT_API_MCP_EXTENSION": "manual:MCP"}, None, False, "Conflicting environment variables"),
        ({"OMH_ENABLED_EXTENSIONS": "x,y"}, None, True, "Cyclic package dependency"),
    ],
)
def test_bootstrap_validation_failures(
    env: dict[str, str], dotenv_map: dict[str, str] | None, use_cycle: bool, pattern: str
) -> None:
    manifests = (
        {"x": ExtensionPackageManifest(id="x", requires=("y",)), "y": ExtensionPackageManifest(id="y", requires=("x",))}
        if use_cycle else _sample_manifests()
    )
    with pytest.raises(BootstrapError, match=pattern):
        resolve_bootstrap_env(env, manifests, dotenv_map=dotenv_map)


def test_bootstrap_dotenv_loading_and_conflict(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    manifests = _sample_manifests()
    env_file = tmp_path / ".env"
    env_file.write_text("OMH_ENABLED_EXTENSIONS=auth\nEXT_AUTH_SECRET=from-dotenv\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    for k in ("OMH_ENABLED_EXTENSIONS", "EXT_AUTH_SECRET", "HINDSIGHT_API_TENANT_EXTENSION", "HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION", "HINDSIGHT_API_HTTP_EXTENSION", "HINDSIGHT_API_HTTP_TARGETS"):
        monkeypatch.delenv(k, raising=False)

    resolved, active = prepare_environment(manifests=manifests, dotenv_path=env_file)
    assert [m.id for m in active] == ["auth"]
    assert resolved["HINDSIGHT_API_HTTP_TARGETS"] == f"{BRIDGE_HTTP_CLASS},ext_auth:AuthHttp"

    for k in ("OMH_ENABLED_EXTENSIONS", "EXT_AUTH_SECRET", "HINDSIGHT_API_TENANT_EXTENSION", "HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION", "HINDSIGHT_API_HTTP_EXTENSION", "HINDSIGHT_API_HTTP_TARGETS"):
        monkeypatch.delenv(k, raising=False)
    bad_env = tmp_path / ".env.bad"
    bad_env.write_text("OMH_ENABLED_EXTENSIONS=audit\nHINDSIGHT_API_HTTP_EXTENSION=rogue:Http\n", encoding="utf-8")
    with pytest.raises(BootstrapError, match="Conflicting configuration in .env"):
        prepare_environment(manifests=manifests, dotenv_path=bad_env)


def test_bootstrap_cli_execvpe_subprocess_and_file_parsers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    alpha_manifests = {"alpha": ExtensionPackageManifest(id="alpha", extensions={"http": "pkg_a:Http"}, required_envs=("EXT_ALPHA_KEY",))}
    monkeypatch.setattr("hindsight_ext_composite.bootstrap.discover_manifests", lambda: alpha_manifests)
    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "alpha")
    monkeypatch.setenv("EXT_ALPHA_KEY", "secret")
    exec_calls: list[tuple[str, list[str], dict[str, str]]] = []
    monkeypatch.setattr(os, "execvpe", lambda file, argv, env: exec_calls.append((file, list(argv), dict(env))))

    assert bootstrap_main(["--", "hindsight-api", "--port", "9000"]) == 0
    assert exec_calls[0][:2] == ("hindsight-api", ["hindsight-api", "--port", "9000"])
    assert exec_calls[0][2]["HINDSIGHT_API_HTTP_EXTENSION"] == "pkg_a:Http"

    clean_env = {k: v for k, v in os.environ.items() if k not in {"OMH_ENABLED_EXTENSIONS", "HINDSIGHT_API_HTTP_EXTENSION"}}
    proc = subprocess.run(
        [sys.executable, "-m", "hindsight_ext_composite.bootstrap", "--", sys.executable, "-c", "print('ok')"],
        cwd=tmp_path, env=clean_env, capture_output=True, text=True, check=True,
    )
    assert proc.stdout.strip() == "ok"

    voice_m = ExtensionPackageManifest(id="voice", file_parsers=("voice_memory.parser:create_parser", "voice_memory.parser:create_parser"))
    assert voice_m.file_parsers == ("voice_memory.parser:create_parser",)
    res_only, _ = resolve_bootstrap_env({"OMH_ENABLED_EXTENSIONS": "voice"}, {"voice": voice_m})
    assert res_only["HINDSIGHT_API_HTTP_EXTENSION"] == BRIDGE_HTTP_CLASS and "HINDSIGHT_API_HTTP_TARGETS" not in res_only

    res_http, _ = resolve_bootstrap_env(
        {"OMH_ENABLED_EXTENSIONS": "voice"},
        {"voice": ExtensionPackageManifest(id="voice", extensions={"http": "voice_memory:VoiceHttp"}, file_parsers=("voice_memory.parser:create_parser",))},
    )
    assert res_http["HINDSIGHT_API_HTTP_EXTENSION"] == "hindsight_ext_composite:CompositeHttpExtension"
    assert res_http["HINDSIGHT_API_HTTP_TARGETS"] == f"{BRIDGE_HTTP_CLASS},voice_memory:VoiceHttp"
