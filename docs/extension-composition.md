# Multi-Package Extension Composition & Packaging

[简体中文](extension-composition.zh-CN.md)

Baseline: Hindsight `v1.3.0` (`hindsight_api/extensions/loader.py`, `hindsight_api/migrations.py`).

## 1. Problem

Hindsight binds a single `module.path:ClassName` per `HINDSIGHT_API_<TYPE>_EXTENSION` env var (and calls `load_dotenv(..., override=True)` at entrypoint startup). When an extension package spans multiple backend hooks plus a Control Plane UI, manually wiring individual class names and frontend flags easily leads to half-enabled packages.

## 2. Package Manifest & Atomic Activation (`OMH_ENABLED_EXTENSIONS`)

Deployments select **packages** via a single source-of-truth switch rather than hand-wiring classes:

```bash
OMH_ENABLED_EXTENSIONS=auth,billing,audit
```

- **Declarative manifest**: Each Python extension package registers an `ExtensionPackageManifest` via `entry_points` (`"oh_my_hindsight.extensions"`), declaring its `id`, every backend extension class (`http`, `operation_validator`, `llm_request`, `model_call`, etc.), optional `file_parsers` factories/classes, optional migration metadata (`migration_versions`, `migration_script_location`, `migration_schema`, `migration_hook`), `has_ui`, `requires` (package dependencies), and `required_envs`.
- **Pre-flight bootstrap (`omh-bootstrap`)**: Runs before `exec hindsight-api` / `exec omh-worker` (via `docker/omh-bin/hindsight-worker`):
  1. Loads `.env` (`load_dotenv_for_entrypoint()`) and reads `OMH_ENABLED_EXTENSIONS`.
  2. Fails fast if any package is missing, dependencies (`requires`) are unsatisfied, required env vars are absent, >1 package claims `TenantExtension` or `MemoriesExtension`, or `.env` mixes manual `HINDSIGHT_API_*_EXTENSION` overrides with `OMH_ENABLED_EXTENSIONS` (which `load_dotenv(..., override=True)` would otherwise clobber).
  3. Expands each active extension point into `HINDSIGHT_API_<TYPE>_EXTENSION` (direct class for 1 target, `Composite*` + `HINDSIGHT_API_<TYPE>_TARGETS` for $\ge 2$ targets), automatically injects `OmhLifecycleBridgeHttpExtension` into `http` when any active package declares migrations, `file_parsers`, or uses `operation_validator`/`memory_defense`, and passes the resolved environment via `os.execvpe`.
- **Frontend alignment**: Control Plane reads the same `OMH_ENABLED_EXTENSIONS` (or a dataplane discovery endpoint backed by it), ensuring backend hooks and UI tabs toggle atomically.

## 3. Backend Composition (`hindsight-ext-composite`)

- **Internal wiring**: Driven automatically by `omh-bootstrap` (direct class when 1 package uses a point; `Composite*` + `HINDSIGHT_API_<TYPE>_TARGETS` when $\ge 2$ packages share a point).

### Composition Rules

1. **Exclusive points (`TenantExtension`, `MemoriesExtension`)**: Never composed; `omh-bootstrap` fails fast if >1 enabled package claims either point.
2. **Registration points (`HttpExtension`, `MCPExtension`)**: Invoke `get_router` / `register_routes` / `register_tools` sequentially on all children (keep route prefixes & tool names disjoint).
3. **`OperationValidatorExtension`**:
   - `precheck` / `validate_*`: Short-circuit on first `ValidationResult` with `allowed=False`; if `accept_with(...)` enriches fields (`contents`, `tags`, `tags_match`, `tag_groups`), propagate enriched context to subsequent children.
   - `on_*_complete`: Broadcast to all children.
   - `filter_*`: Pipeline output of each child into the next.
4. **`MemoryDefenseExtension`**: Pipeline `screen()`; short-circuit on `block`, pass redacted `content` to the next child on `redact`.
5. **`LLMRequestExtension`**: Sequential override resolution merging `llm`, `api_key`, and `headers` across children (`CompositeLLMRequestExtension`).
6. **`ModelCallExtension`**: Fan-out `record()` and `record_operation()` to all children.
7. **Context, Lifecycle & `file_parsers`**: `set_context()`, `on_startup()`, and `on_shutdown()` forward to every child. `OmhLifecycleBridgeHttpExtension` wraps `MemoryEngine.initialize()` (with `on_startup()` as an idempotent fallback) to run manifest-declared migrations and register `file_parsers` onto `memory._parser_registry` before background pollers start, bridges `on_startup()` / `on_shutdown()` to `OperationValidatorExtension` and `MemoryDefenseExtension` in the API process, and closes registered `file_parsers` on shutdown; standalone workers use `omh-worker` (`docker/omh-bin/hindsight-worker`) to run file-parser extension migrations and register/close `file_parsers`. Composite wrappers keep `alembic_version_locations()` returning `[]`.
8. **Config isolation**: Each sub-extension should read its own custom env prefix (e.g., `EXT_BILLING_*`) or a dedicated sub-prefix stripped by the composite.
9. **Zero cross-extension imports (even in unified builds)**: Extension packages (`extensions/<pkg>/` and `control-plane/overlay/src/extensions/<pkg>/`) must never directly `import` another extension package (`hindsight_ext_<other>` or `@/extensions/<other>`). Even though all packages are bundled together in the unified image, runtime deployments can enable `OMH_ENABLED_EXTENSIONS=B` without `A` (bypassing `omh-bootstrap` activation, `requires`, env, and migration checks if `B` imports `A` directly) and future distributions may prune or split individual extension directories. Declare runtime dependencies via `manifest.requires` and collaborate through extension-point pipelines, shared core/composition SDKs, or HTTP/data contracts instead.
10. **Deterministic execution ordering & side-effect hygiene**: Because pipelines (`validate_*`, `filter_*`, `screen()`) are order-sensitive, `omh-bootstrap` orders active packages by `manifest.requires` topological sort first and preserves the declared order in `OMH_ENABLED_EXTENSIONS` on ties. Keep `precheck` / `validate_*` free of irreversible side effects (e.g., billing deductions or audit commits) and defer state-mutating commits to `on_*_complete` so later validators rejecting a request never leave partial side effects.

## 4. Database Selection & Auto-Migration Rules

### 4.1 Control-Plane DB vs Data-Plane Store

- **Control/governance extensions** (billing, RBAC, quotas, audit, routing): Target **PostgreSQL only** (including `pg0`; Oracle and non-PG dialects are intentionally unsupported). Support an optional `EXT_<PKG>_DATABASE_URL` (and optional `EXT_<PKG>_MIGRATION_DATABASE_URL`), falling back to Hindsight's `HINDSIGHT_API_MIGRATION_DATABASE_URL` / `HINDSIGHT_API_DATABASE_URL` when unset. This lets any deployment run shared-DB (zero extra config), shared-extension-DB, or dedicated-DB-per-extension without code changes.
- **Storage extensions (`MemoriesExtension`)**: Target the data-plane store (vector/graph/search engine or external DB) and automate schema/index upgrades in `initialize()` and `ensure_bank_storage(bank_id)`.

### 4.2 Self-Managed Alembic Migrations (Add/Remove Safe)

Sharing Hindsight's `alembic_version` table breaks when switching packages (e.g. `A+B` -> `B+C`): removing `A` leaves an orphaned revision in `alembic_version`, causing `migrations.py` to swallow `ResolutionError` and skip all core, `B`, and `C` migrations. Every relational extension must instead:

1. Fail fast at startup if the resolved database URL is not PostgreSQL (`dialect.name != "postgresql"`).
2. Declare `migration_versions` / `migration_script_location` (or `migration_hook`) on `ExtensionPackageManifest` so `OmhLifecycleBridgeHttpExtension` runs Alembic after `pg0`/DB initialization (via `asyncio.to_thread`) against each package's resolved `db_url` with an isolated `version_table="alembic_version_ext_<pkg>"` and `down_revision = None`. (Do not run migrations inside `LLMRequestExtension` or `ModelCallExtension` `on_startup()`, which executes before `pg0` starts.)
3. Coordinate multi-replica startup using a two-argument advisory lock `pg_try_advisory_lock(0x4F4D48, objid)` on the target PostgreSQL DB (with `classid=0x4F4D48` isolated from core's `classid=0`).
4. Never declare cross-DB physical SQL `FOREIGN KEY` constraints to core tables (`banks`, `documents`); store logical `(tenant_schema, bank_id)` columns with indexes instead.
5. Define both top-level `def upgrade()` and `def downgrade()` in every Alembic revision file (for manual rollback readiness), never escape migration transactions via `op.execute("COMMIT")`, and wrap any `CONCURRENTLY` DDL inside `with op.get_context().autocommit_block():`.

## 5. Frontend Composition & Runtime Activation

- **Single unified image + runtime activation (default)**: Compile all independent extension UI modules into the Control Plane image via a static `src/extensions/registry.ts`, and gate tab/page visibility (`extensionId` in `OMH_ENABLED_EXTENSIONS` + `isVisible`) and `/api/ext/*` access at runtime, matching the active backend packages so switching `A+B` -> `B+C` requires only an env update and restart.
- **Directory isolation (preserving future build-time pruning)**: Each extension package keeps its UI under an isolated folder (`extensions/<pkg>/ui/` or `control-plane/overlay/src/extensions/<pkg>/`) and **never imports another extension**, so a build-time subset generator can be introduced later if customer-specific pruning is ever needed.

## 6. Unified Packaging Checklist

1. Package all standalone Python extensions + `hindsight-ext-composite` (including `omh-bootstrap` and `omh-worker`) into the unified API image.
2. Assemble the unified Control Plane image (`apply-overlay.sh` -> `npm run build`).
3. Activate the desired extension packages at runtime via `OMH_ENABLED_EXTENSIONS` (validated and expanded automatically by `omh-bootstrap`).
