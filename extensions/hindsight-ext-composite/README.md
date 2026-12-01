# `hindsight-ext-composite`

[简体中文](README.zh-CN.md)

Composable backend extension wrappers, atomic package activation CLI (`omh-bootstrap`), and isolated PostgreSQL Alembic migration utilities for **oh-my-hindsight**.

## Components

- **Composite Wrappers** (`hindsight_ext_composite.composites`):
  - `CompositeHttpExtension` — sequential router/root-router composition with fail-fast `ValueError` on duplicate `(method, path)` routes.
  - `CompositeMCPExtension` — sequential tool registration with fail-fast `ValueError` on duplicate tool names.
  - `CompositeOperationValidator` — short-circuit rejection, `ValidationResult.accept_with(...)` enrichment propagation, `on_*_complete` broadcast, and `filter_*` / `resolve_*` / `*_scope` pipelines.
  - `CompositeMemoryDefense` — `screen()` pipeline with `BLOCK` short-circuit and `REDACT` content chaining.
  - `CompositeLLMRequestExtension` — sequential override resolution merging `llm`, `api_key`, and `headers`.
  - `CompositeModelCallExtension` — synchronous `record()` / `record_operation()` fan-out.
  - All composites forward `set_context()`, `on_startup()`, and `on_shutdown()`, and return `[]` from `alembic_version_locations()`.
- **Manifest & Bootstrap CLI** (`omh-bootstrap`):
  - Discovers `ExtensionPackageManifest` objects registered under entry-point group `oh_my_hindsight.extensions` (including optional `migration_versions`, `migration_script_location`, `migration_schema`, and `migration_hook`).
  - Reads `OMH_ENABLED_EXTENSIONS`, loads `.env` (`override=True`), fails fast on missing packages, unsatisfied `requires`, missing `required_envs`, `TenantExtension` / `MemoriesExtension` mutual exclusion, or conflicting manual `HINDSIGHT_API_*_EXTENSION` overrides.
  - Expands active extension points to direct classes (1 target) or `Composite*` + `HINDSIGHT_API_<TYPE>_TARGETS` ($\ge 2$ targets), automatically injects `OmhLifecycleBridgeHttpExtension` when active packages declare migrations or use `operation_validator`/`memory_defense`, and runs `os.execvpe`.
- **Post-`pg0` Lifecycle Bridge & Self-Managed Migrations** (`OmhLifecycleBridgeHttpExtension`, `run_extension_migrations()`):
  - Runs manifest-declared migrations in topological order inside HTTP lifespan `on_startup()` (after `MemoryEngine.initialize()` and `pg0` startup) and bridges `on_startup()` / `on_shutdown()` to `OperationValidatorExtension` and `MemoryDefenseExtension`.
  - Resolves `EXT_<PKG>_MIGRATION_DATABASE_URL` / `EXT_<PKG>_DATABASE_URL`, falling back to `HINDSIGHT_API_MIGRATION_DATABASE_URL` / `HINDSIGHT_API_DATABASE_URL`.
  - Fails fast on non-PostgreSQL dialects.
  - Coordinates multi-replica startup via two-arg PG advisory lock `(0x4F4D48, objid)` and upgrades Alembic in `asyncio.to_thread()` using `version_table="alembic_version_ext_<pkg>"`.

## Running Tests

```bash
cd extensions/hindsight-ext-composite
uv run pytest
```

If `OMH_TEST_POSTGRES_URL` is unset, PostgreSQL integration tests automatically start an embedded `pg0` instance.
