# Hindsight Extension Points & Integration Rules

[简体中文](extension-points.zh-CN.md)

Baseline: Hindsight [`v1.3.1`](https://github.com/vectorize-io/hindsight/releases/tag/v1.3.1) (`931ace5ed911be6e988ed388f115823eb25109f6`).

## 1. Non-Invasive Boundary

- `upstream/hindsight/` must remain completely clean (`git status --porcelain` is empty).
- Backend extensions implement Hindsight's official `Extension` interfaces and ship as independent Python packages.
- Hindsight's extension system is not a dynamic plugin marketplace; it is a set of 8 stable hook interfaces defined in `hindsight_api.extensions.loader.EXTENSION_KINDS`, each bound at startup via an environment variable.

## 2. Loading, Configuration & Lifecycle

Every extension inherits from `hindsight_api.extensions.base.Extension` and is configured via:

```bash
HINDSIGHT_API_<TYPE>_EXTENSION=mypackage.module:MyExtensionClass
```

- **Auto-collected config**: Any env var matching `HINDSIGHT_API_<TYPE>_*` (except `*_EXTENSION`) is stripped of its prefix, lowercased, and passed as `config: dict[str, str]` to `__init__(self, config)`.
- **Lifecycle & Migrations**:
  - `async def on_startup(self) -> None` / `async def on_shutdown(self) -> None`.
  - Upstream `v1.3.1` only invokes `on_startup()`/`on_shutdown()` directly on `TenantExtension` and `HttpExtension` (in HTTP API lifespan, after `pg0` starts) and on `LLMRequestExtension` and `ModelCallExtension` (in `MemoryEngine.initialize()`/`close()`, *before* `pg0` starts). `OperationValidatorExtension` and `MemoryDefenseExtension` are bridged via `OmhLifecycleBridgeHttpExtension` in the API process (use lazy initialization in standalone workers), while `MCPExtension` receives neither `ExtensionContext` nor `on_startup()`/`on_shutdown()` from upstream.
  - `@classmethod def alembic_version_locations(cls) -> list[str]` exists on `Extension`, but pluggable `oh-my-hindsight` extensions **must not** register into core's `alembic_version` (removing an extension later triggers `ResolutionError` in `migrations.py` and causes core/sibling migrations to be skipped). Instead, declare `migration_versions` / `migration_script_location` / `migration_hook` on `ExtensionPackageManifest` (executed after `pg0`/DB startup via `OmhLifecycleBridgeHttpExtension` with an isolated `version_table`, see [Multi-Package Composition](extension-composition.md)).
- **System Context (`ExtensionContext`)**:
  - `await self.context.run_migration(schema)`: Creates and migrates a PostgreSQL schema (including extension Alembic branches).
  - `self.context.get_memory_engine()`: Accesses `MemoryEngineInterface` for retain/recall/reflect operations.

## 3. The 8 Official Extension Points

### 3.1 `TenantExtension` (`HINDSIGHT_API_TENANT_EXTENSION`)

- **Responsibility**: Request authentication (`authenticate`, `authenticate_mcp`), tenant schema selection (`TenantContext(schema_name=...)`), tenant discovery (`list_tenants`), tenant config overrides (`get_tenant_config`, `get_allowed_config_fields`), and bank-scoped extra tables (`extra_bank_tables`, `provision_bank_tables`).
- **Built-in / Official**: `DefaultTenantExtension`, `ApiKeyTenantExtension`, `SupabaseTenantExtension`, `StaticKeysTenantExtension`.
- **Put here**: Parsing `Authorization`, validating JWT/API keys, mapping user/org to schema, triggering `run_migration(schema)`.
- **Keep out**: Fine-grained RBAC, quota deduction, billing, HTTP/MCP route registration.

### 3.2 `OperationValidatorExtension` (`HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION`)

- **Responsibility**: Fine-grained authorization, rate limiting, quota/balance checks, audit logging, and parameter enrichment across 30+ operation hooks (`precheck`, `validate_retain`, `validate_recall`, `validate_reflect`, `validate_bank_read`, `validate_bank_write`, `on_*_complete`, `filter_bank_list`, `filter_mcp_tools`, `resolve_tag_scope`, `filter_retain_facts`, etc.).
- **Return types**: `ValidationResult.accept()`, `ValidationResult.accept_with(...)` (to enrich `contents`, `tags`, `tags_match`, `tag_groups`), or `ValidationResult.reject(reason, status_code=403)`.
- **Keep out**: Parsing JWT/schema selection (belongs in `TenantExtension`), adding new HTTP/MCP routes.

### 3.3 `HttpExtension` (`HINDSIGHT_API_HTTP_EXTENSION`)

- **Responsibility**: Mount custom FastAPI routes onto the dataplane via `get_router(memory: MemoryEngine) -> APIRouter` (or `register_routes`).
- **Put here**: Custom billing/usage/audit endpoints, admin data APIs, webhook receivers.
- **Keep out**: Re-implementing core `retain`/`recall`/`reflect` authorization (use `OperationValidatorExtension`), browser cookie sessions or React UIs.

### 3.4 `MCPExtension` (`HINDSIGHT_API_MCP_EXTENSION`)

- **Responsibility**: Register additional FastMCP tools via `register_tools(self, mcp: FastMCP, memory: MemoryEngine) -> None`.
- **Keep out**: Filtering visibility of built-in MCP tools (use `OperationValidatorExtension.filter_mcp_tools()`).

### 3.5 `MemoryDefenseExtension` (`HINDSIGHT_API_MEMORY_DEFENSE_EXTENSION`)

- **Responsibility**: Retain-time content screening via `screen(*, policy, bank_id, document_id, content, tags) -> DefenseDecision` (`allow`, `redact`, or `block`).
- **Built-in**: `MemoryDefenseRegexExtension` (screens `sensitive_data` via regex).
- **Keep out**: User/org auth, bank ACLs, usage metering.

### 3.6 `LLMRequestExtension` (`HINDSIGHT_API_LLM_REQUEST_EXTENSION`)

- **Responsibility**: Per-call dynamic LLM model/provider/credential/header overrides before LLM execution (`LLMRequestTarget` -> `LLMRequestOverrides` or `LLMRequestRefused`).
- **Official package**: `BankLLMRoutingExtension` (`hindsight-extensions/bank-llm-routing/`).

### 3.7 `ModelCallExtension` (`HINDSIGHT_API_MODEL_CALL_EXTENSION`)

- **Responsibility**: Structured telemetry export on every model call (`record(call: ModelCall)`, non-blocking in-memory buffer flushed on `on_shutdown()`) and operation run (`record_operation(run: OperationRun)`).

### 3.8 `MemoriesExtension` (`HINDSIGHT_API_MEMORIES_EXTENSION`)

- **Responsibility**: Replace the core memory storage and multi-path retrieval backend (default: `PostgresMemories`). Exposes `initialize()` (global schema/index/collection setup before engine boot), `ensure_bank_storage(bank_id)` (idempotent per-bank provisioning), and named `start_store_migration` / `store_migration_status` hooks for derived-state backfills. Note: Blob/attachment storage is a separate backend abstraction (`FileStorage`: PG / S3 / GCS / Azure), not part of `EXTENSION_KINDS`.

## 4. Quick Decision Guide

```text
Who is the user & which schema?        -> TenantExtension
Can they perform this operation/quota? -> OperationValidatorExtension
New dataplane REST endpoints?          -> HttpExtension
New MCP tools?                         -> MCPExtension
Filter/redact retain content?          -> MemoryDefenseExtension
Route LLM model/key per bank/op?       -> LLMRequestExtension
Export model/operation telemetry?      -> ModelCallExtension
Replace core memory DB/retrieval?      -> MemoriesExtension
```
