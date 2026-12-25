# `pg-bank-sharding` Design Document

[简体中文](DESIGN.zh-CN.md)

## 1. Background & Motivation

In Hindsight's default PostgreSQL backend, multi-tenancy isolates tenants by PostgreSQL **schema** (`TenantContext(schema_name=...)`), while all banks belonging to the same tenant share a single set of **29 persistent business/cache tables** inside that tenant schema (plus `alembic_version` for schema-level migration tracking, which is naturally tenant-schema-scoped rather than per-bank).

### 1.1 Multi-Bank Shared Table Inventory (29 Tables)

Core enumerates persistent tables via `BACKUP_TABLES` (`hindsight_api/admin/cli.py`, together with `bank_stats_cache`):

| Category | Tables | Count | Bank Scoping |
| :--- | :--- | :---: | :--- |
| **Core Memories, Documents & Graph (`STORE_TABLES`)** | `documents`, `chunks`, `memory_units`, `invalidated_memory_units`, `entities`, `unit_entities`, `entity_cooccurrences`, `memory_links` | 8 | Direct `bank_id` column (or FK cascade via `memory_units` / `entities` for `unit_entities` and `entity_cooccurrences`) |
| **Knowledge Banks** | `kb_documents`, `kb_passages`, `kb_passage_vectors`, `kb_staged_passages`, `kb_staged_passage_vectors` | 5 | `bank_id` composite primary key |
| **Attachment Blobs** | `file_storage` | 1 | `storage_key` PK + `data BYTEA` (empty when S3/GCS/Azure `FileStorage` is used) |
| **Bank Control Plane & Routing** | `banks`, `bank_aliases`, `bank_stats_cache`, `directives`, `webhooks` | 5 | `bank_id` column (`webhooks.bank_id` nullable for tenant-wide webhooks) |
| **Synthesized State & Metadata** | `mental_models`, `mental_model_history`, `knowledge_pages`, `observation_history`, `attachments` | 5 | `bank_id` column |
| **Transactional Queues & Logs** | `async_operations`, `graph_maintenance_queue`, `entity_maintenance_queue`, `audit_log`, `llm_requests` | 5 | `bank_id` column (nullable on `audit_log` / `llm_requests`) |

### 1.2 Why `MemoriesExtension` Only Owns 8 Tables (And Where the Remaining 21 Go)

Hindsight intentionally separates **data-plane retrieval workload** from **control-plane and transactional state** into three orthogonal storage abstractions instead of handing all 29 tables to `MemoriesExtension`:

1. **8 `STORE_TABLES` → `MemoriesExtension`**: These 8 tables hold the bulk of data volume that grows with memory count and serve all 4 recall arms (semantic ANN, BM25, graph expansion, temporal filtering). `MemoriesExtension` (`hindsight_api/engine/memories/base.py`) decouples them from raw SQL so an alternative engine or layout can own them without re-implementing control-plane logic.
2. **5 `kb_*` tables → `KnowledgeStore` (`HINDSIGHT_API_KB_STORE_EXTENSION`)**: Knowledge banks have their own ingestion/passage/vector lifecycle and dedicated storage seam (`hindsight_api/knowledge/store.py`).
3. **1 `file_storage` table → `FileStorage`**: Raw attachment bytes are handled by the independent `FileStorage` abstraction (PG / S3 / GCS / Azure).
4. **15 remaining tables → stay in PostgreSQL**:
   - **Control-plane anchors (`banks`, `bank_aliases`, `bank_stats_cache`, `directives`, `webhooks`)**: `banks` is the authoritative anchor for auth/validator hooks, cross-bank queries, async jobs, and cascades; row counts are tiny.
   - **Synthesized state & metadata (`mental_models`, `mental_model_history`, `knowledge_pages`, `observation_history`, `attachments`)**: Small per-bank summaries/metadata rather than raw fact/edge volume.
   - **Queues & retention-bound logs (`async_operations`, `graph_maintenance_queue`, `entity_maintenance_queue`, `audit_log`, `llm_requests`)**: Worker task claiming relies on PostgreSQL row-level locking and transactional semantics, while logs are bounded by retention sweeps.

Forcing `MemoriesExtension` to own those 15 tables would require external engines or sharding extensions to re-implement transactional task queues, routing, configuration, and audit semantics.

### 1.3 Shared-Table Scaling Bottlenecks

As `bank_count * memories_per_bank` grows within a single tenant schema, keeping all banks in the same 8 shared `STORE_TABLES` hits structural PostgreSQL bottlenecks (several of which are documented in upstream issues):
- **Vector index & planner overhead**: Per-bank partial vector indexes (`world`, `experience`, `observation`) all live on the shared `memory_units` table, causing lock-table exhaustion and planning overhead at thousands of banks (`#3485`, `#4615`).
- **Limits of `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS` (and why it remains necessary)**: Upstream provides `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS` so small banks skip partial vector indexes on `memory_units` and fall back to `(bank_id, fact_type)` B-tree + top-N sorting. This is highly valuable for keeping **existing (`shared`) long-tail small banks** fast and preventing empty-index planner bloat, and **we strongly recommend keeping a positive `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS` enabled in production** even after adopting `pg-bank-sharding`. However, it cannot solve the full scaling problem on its own:
  - Once thousands of *large* banks exceed the threshold, shared `memory_units` still accumulates thousands of partial vector indexes;
  - It does not relieve shared B-tree / GIN (`search_vector`, `entities` trigram) index bloat, hot-vs-cold page cache eviction, whole-table `VACUUM` / `ANALYZE` cost, or dead-tuple bloat when deleting large banks.
- **Shared index bloat & vacuum scope**: Global B-tree/GIN indexes and autovacuum/analyze operate across the entire shared relation (`memory_units`, `memory_links`, `entities`, `documents`, `chunks`), causing cache contention between hot and cold banks.
- **Why not one `TenantExtension` schema per bank**: Assigning a separate PostgreSQL schema per bank breaks tenant-scoped cross-bank capabilities (`list_banks`, `bank_aliases`, linked `knowledge_banks` in `reflect`), multiplies 29-table Alembic migrations, and degrades background schema-walk polling at thousands of schemas (`#5407`).

`pg-bank-sharding` solves this without modifying `upstream/hindsight/` and without introducing a second external storage engine.

## 2. Goals & Non-Goals

### Goals
1. **Per-bank data-plane isolation in PG**: Split the 8 `STORE_TABLES` (`documents`, `chunks`, `memory_units`, `invalidated_memory_units`, `entities`, `unit_entities`, `entity_cooccurrences`, `memory_links`) into dedicated per-bank tables (`<prefix>_*`) inside the **same tenant schema**.
2. **Keep control-plane tables unified**: Leave the remaining 21 tables (`banks`, `bank_aliases`, `bank_stats_cache`, `directives`, `webhooks`, `mental_models`, `mental_model_history`, `knowledge_pages`, `observation_history`, `attachments`, `async_operations`, `graph_maintenance_queue`, `entity_maintenance_queue`, `audit_log`, `llm_requests`, `kb_*`, `file_storage`) untouched in the tenant schema so `list_banks`, `reflect`, worker polling, and core migrations continue working seamlessly.
3. **Zero-migration rollout for existing banks**: Leave existing banks on the shared core tables (`backend = 'shared'`) and route only new banks / newly enabled customers (`backend = 'sharded'`).
4. **Upstream non-invasiveness**: Keep `upstream/hindsight/` completely untouched (`git status --porcelain` clean), aligning with `oh-my-hindsight` CI compliance rules.

### Non-Goals
- Online zero-downtime live cutover / backfill from shared tables to sharded tables for existing banks (explicitly out of scope for v1; existing banks remain on `shared`).
- Splitting `kb_*` (`KnowledgeStore`) or `file_storage` (`FileStorage`), which already have dedicated extension abstractions.
- Cross-tenant or cross-database sharding in v1 (all sharded tables remain in the tenant's PostgreSQL schema).

## 3. Architecture Overview

`pg-bank-sharding` implements a hybrid `PostgresMemories` subclass (`ShardedPostgresMemories`) registered via `ExtensionPackageManifest` (`id = "pg_bank_sharding"`).

```mermaid
flowchart TD
    Req["API / Worker SQL Operation (tenant_schema, bank_id, conn)"] --> Store["ShardedPostgresMemories(PostgresMemories)"]
    Store --> RouteDB[("_omh_pg_bank_sharding.bank_storage_routes")]
    RouteDB -->|"backend = 'shared' (legacy banks)"| Shared["shard_prefix_scope(None) -> {tenant_schema}.memory_units etc."]
    RouteDB -->|"backend = 'sharded' (new banks)"| Sharded["shard_prefix_scope(prefix) -> {tenant_schema}.{prefix}_*"]
    Req --> Control["Control-Plane Queries -> {tenant_schema}.banks / async_operations / mental_models"]
```

### Key Hybrid-Router Contract
- **`PostgresMemories` subclass (`store_owned = False`, `store_owned_for(bank_id) -> False`)**:
  - Because `isinstance(get_memories(), PostgresMemories)` is `True`, `sql_memories()` returns the exact same `ShardedPostgresMemories` instance, and Hindsight executes 100% of its native PostgreSQL SQL pipelines (streaming & delta `orchestrator.py` retain, attachments, mental models & knowledge pages, 4-arm recall, consolidation, curation, and transfer) directly on its pooled `conn`!
  - Mixed schemas keep `mental_models` vector and BM25 indexes intact during core `migrations.py` runs.
- **Centralized runtime seam module (`_seams.py`)**:
  - Scopes `fq_store_table` / `fq_store_table_explicit` via `ContextVar` (`shard_prefix_scope` / `shard_route_scope`) so `'shared'` banks resolve `{schema}.<table>` while `'sharded'` banks resolve `{schema}."<prefix>_<table>"` across `STORE_TABLES` (leaving all 21 control-plane tables untouched).
  - Skips shared-table partial vector index builds (`create_bank_vector_indexes` and `plan_bank_vector_indexes`) on `'sharded'` banks while preserving `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS` behavior for `'shared'` banks.

### Design Choice: In-Process Extension Routing vs. External DB Sharding Proxy
From first principles, putting a generic SQL-rewriting database proxy in front of PostgreSQL is a poor fit for Hindsight's workload and `oh-my-hindsight`'s non-invasive rules:
1. **Two-way coupling trap**: A proxy either has to internalize Hindsight-specific lifecycle semantics (`LIKE` shard provisioning, intra-group cascade FKs, `pg_catalog` template-diff upgrades, online `embedding_next` `reembed` swaps, and guard triggers), turning the proxy into a parallel re-implementation of Hindsight, **or** Hindsight's DDL and SQL must be rewritten to fit fixed proxy sharding buckets—violating the non-invasive upstream constraint and losing `DROP TABLE` instant space reclamation and zero-migration legacy coexistence.
2. **PG extension & SQL sensitivity**: Four-arm recall and maintenance rely heavily on PostgreSQL-specific operators (`pgvector` / `vchord` / `pgvectorscale`, `pg_textsearch` / `pgroonga`), generated `tsvector` columns, `unnest(...)` batch CTEs, `SET LOCAL` session toggles, `CONCURRENTLY`, `xmin` checks, and `pg_catalog` introspection, which L7 SQL proxies frequently break or misroute.
3. **Scale-out evolution without an SQL proxy**: Single-PG sharding isolates indexes, data, and `VACUUM` cleanly with zero extra network hop. When horizontal multi-node scale-out is actually needed later, extending `bank_storage_routes` with a `node_id` / `shard_dsn` (in-process multi-pool routing inside `ShardedPostgresMemories`, or tenant-level PG cells) scales cleanly with native PG fidelity and no SQL-parsing middleware.

## 4. Routing Metadata & Anti-Split-Brain Design

### 4.1 Isolated Metadata Schema
Following `oh-my-hindsight` relational hygiene rules, routing metadata lives in a dedicated schema (`_omh_pg_bank_sharding`) managed by the extension's own Alembic configuration (`version_table="alembic_version_ext_pg_bank_sharding"`, no physical SQL `FOREIGN KEY` to core `banks`):

```sql
CREATE SCHEMA IF NOT EXISTS _omh_pg_bank_sharding;

CREATE TABLE IF NOT EXISTS _omh_pg_bank_sharding.bank_storage_routes (
    tenant_schema         TEXT NOT NULL,
    bank_id               TEXT NOT NULL,
    backend               TEXT NOT NULL CHECK (backend IN ('shared', 'sharded', 'deleted')),
    table_prefix          TEXT,
    synced_core_revision  TEXT,
    shard_schema_version  INTEGER NOT NULL DEFAULT 0,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_schema, bank_id),
    UNIQUE (tenant_schema, table_prefix)
);
```

*(Note: PostgreSQL allows multiple `NULL` values under a `UNIQUE` constraint, so `'shared'` rows with `table_prefix IS NULL` coexist freely while `'sharded'` rows in the same `tenant_schema` are guaranteed unique prefixes. Using the `_omh_` leading-underscore prefix avoids colliding with normal tenant schema names; custom `TenantExtension` implementations should also treat `_omh_*` as a reserved schema prefix alongside `public` and `pg_*`.)*

### 4.2 Immutable Routing Assignment (Preventing Split-Brain)
1. **Composite key `(get_current_schema(), bank_id)`**: The router resolves the active tenant schema via `hindsight_api.schema_context.get_current_schema()` (or explicit `schema` on admin methods). Different tenants with identical `bank_id` values (e.g. `default`) remain strictly isolated.
2. **Legacy safety net**:
   - On rollout (or lazily when an unrouted bank is encountered), any `(tenant_schema, bank_id)` already present in `"<tenant_schema>".banks` is initially recorded as `backend = 'shared'`; manual or automatic online promotion may later publish a shard under the bank fence.
   - Explicit static mode flags decide new-bank assignment. Default `auto` and durable per-bank policy also control online promotion of existing shared banks; published routes change only through coordinated cutover.
3. **Creation-time atomic lock-in & collision-free prefix allocation**:
   - Hindsight invokes `ensure_bank_storage(bank_id)` **before** inserting into `"<tenant_schema>".banks` (both on explicit `create_bank` and lazy retain creation).
   - For `'sharded'` banks, `ensure_bank_storage(bank_id)` allocates `table_prefix` in a short internal loop without requiring outer request retries:
     1. Generate `candidate = f"bank_{secrets.token_hex(4)}"` and execute `INSERT INTO ... VALUES (...) ON CONFLICT DO NOTHING RETURNING table_prefix`.
     2. If `candidate` is returned, use it and proceed to table creation.
     3. If `None` is returned, run `SELECT table_prefix FROM ... WHERE tenant_schema = $1 AND bank_id = $2`: if a row exists, another concurrent request for the same bank just committed the route (adopt its `table_prefix`); if not, the `UNIQUE (tenant_schema, table_prefix)` constraint collided with another bank—simply continue the loop with a fresh `secrets.token_hex(4)`.
4. **Cross-process routing consistency (API + Worker)**:
   - See [Section 4.3](#43-direct-async-routing-lookup--optional-high-rtt-cache) for direct async route resolution on the active `conn` (`TTL = 0.0` default).

### 4.3 Direct Async Routing Lookup

Because `ShardedPostgresMemories` subclasses `PostgresMemories` with `store_owned_for(bank_id) -> False`, synchronous `store_owned_for` never needs to query PostgreSQL:

1. **Zero cross-process route cache**:
   - Eliminates cross-process staleness windows, split-brain write risks during online promotion cutover, sync `psycopg2` fallback thread pools, and deleted `'shared'` bank reuse restrictions.
   - Deleting a `'sharded'` bank writes a `'deleted'` tombstone (`table_prefix = NULL`) so concurrent workers inserting into `banks` cannot mistake a recreated bank for a pre-sharding legacy `'shared'` bank; deleting a `'shared'` bank removes its `'shared'` route row so recreating that `bank_id` follows current policy cleanly.
2. **Active-`conn` reuse, per-checkout memoization & `to_regclass` open-tx safety**:
   - Each async `PostgresMemories` call resolves `(tenant_schema, bank_id)` directly on the caller's checked-out `DatabaseConnection` (zero extra pool `acquire`), memoizing the resolved `BankRoute` on that `DatabaseConnection` checkout and across nested same-bank calls (`shard_route_scope`) so an entire multi-step retain transaction pays only a single sub-millisecond PK lookup (`list_bank_rows` / `bank_page_rows` / `bank_fact_counts` use batched `WHERE tenant_schema = $1 AND bank_id = ANY($2)`).
   - Before `_omh_pg_bank_sharding.bank_storage_routes` is observed ready (e.g., standalone worker booting ahead of API migrations), `RouteStore` probes `SELECT to_regclass('_omh_pg_bank_sharding.bank_storage_routes') IS NOT NULL` first so missing-table checks never raise `UndefinedTableError` or abort an open caller transaction.

## 5. Per-Bank Table Lifecycle (`<prefix>_*`)

### 5.1 Identifier Naming & Bank Association

PostgreSQL enforces a **63-byte limit** on table, index, and constraint identifiers, and `bank_id` may be arbitrary text or later renamed via `hindsight-admin rename-bank`.

1. **Prefix generation (`table_prefix`)**:
   - Each sharded bank is assigned an stable **13-character** prefix `bank_<8_hex>` via `f"bank_{secrets.token_hex(4)}"` (e.g. `bank_3f8a9c12`), persisted in `bank_storage_routes.table_prefix` under `UNIQUE (tenant_schema, table_prefix)`.
   - All 8 tables for that bank share this single `table_prefix`:
     - `bank_<8_hex>_documents` (23 chars)
     - `bank_<8_hex>_chunks` (20 chars)
     - `bank_<8_hex>_memory_units` (26 chars)
     - `bank_<8_hex>_invalidated_memory_units` (38 chars, longest table name)
     - `bank_<8_hex>_entities` (22 chars)
     - `bank_<8_hex>_unit_entities` (27 chars)
     - `bank_<8_hex>_entity_cooccurrences` (34 chars)
     - `bank_<8_hex>_memory_links` (26 chars)
   - Because the longest existing core index/constraint name on `STORE_TABLES` is 44 characters (`fk_entity_cooccurrences_entity_id_1_entities`), directly prepending `<prefix>_` yields at most `13 + 1 + 44 = 58 <= 63` bytes. **No custom index/constraint abbreviation mapping is needed**, and template-diff sync can reuse core names verbatim with `<prefix>_` prepended.

2. **How the 8 tables associate with a specific bank**:
   - **Routing mapping (lookup path)**: `_omh_pg_bank_sharding.bank_storage_routes` stores the binding `(tenant_schema, bank_id) -> table_prefix`. At runtime, `resolve_table(schema, bank_id, logical_table)` looks up `table_prefix` and resolves `logical_table` to `"<schema>"."<table_prefix>_<logical_table>"`.
   - **In-row `bank_id` retention (data path)**: Because the 8 tables are cloned from the core tables via `LIKE`, every table keeps its original `bank_id` column (and `bank_id`-prefixed keys/indexes). Existing SQL predicates (`WHERE bank_id = $1`) continue working unchanged, and an operator inspecting any `bank_*` table in `psql` can also see the owning `bank_id` directly on the rows.

### 5.2 Provisioning (`ensure_bank_storage`)
For `backend = 'sharded'`, `ensure_bank_storage(bank_id)` runs idempotently inside `"<tenant_schema>"`:
1. **Clone structure from core tables**: Use PostgreSQL `CREATE TABLE IF NOT EXISTS ... (LIKE ...)` against the 8 core tables in the same schema (which Alembic keeps up to date):
   - `documents`
   - `chunks`
   - `memory_units`
   - `invalidated_memory_units`
   - `entities`
   - `unit_entities`
   - `entity_cooccurrences`
   - `memory_links`
   Use `INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES INCLUDING GENERATED` (while renaming cloned indexes/constraints with `<prefix>_` to avoid schema-wide name collisions and skipping any per-bank partial vector indexes).
   - **Concurrency guard**: Two concurrent first-time `retain` requests for the same new `bank_id` can invoke `ensure_bank_storage(bank_id)` simultaneously. Serialize table provisioning per `(tenant_schema, bank_id)` with a PostgreSQL advisory lock (e.g., `pg_advisory_xact_lock`) to avoid `pg_type_typname_nsp_index` duplicate errors on concurrent `CREATE TABLE IF NOT EXISTS`.
2. **Restore intra-group `ON DELETE CASCADE` foreign keys**:
   - PostgreSQL `LIKE` does **not** copy foreign keys.
   - **Do NOT add a foreign key to `"<tenant_schema>".banks`** (otherwise `hindsight-admin restore` executing `TRUNCATE banks CASCADE` would wipe sharded tables not present in `BACKUP_TABLES`, and `scripts/check_extension_hygiene.py` explicitly forbids SQL `REFERENCES` to core tables).
   - **DO add intra-group `ON DELETE CASCADE` foreign keys** among the bank's 8 tables so single-document and single-unit deletes cascade identically to `PostgresMemories`:
     - `<prefix>_chunks` → `<prefix>_documents`
     - `<prefix>_memory_units` → `<prefix>_documents`
     - `<prefix>_unit_entities` → `<prefix>_memory_units` and `<prefix>_entities`
     - `<prefix>_entity_cooccurrences` → `<prefix>_entities`
     - `<prefix>_memory_links` → `<prefix>_memory_units` (deferrable initially deferred, matching core) and `<prefix>_entities`
3. **Build a full-table vector index on `<prefix>_memory_units`**:
   - Use `hindsight_api._vector_index.configured_vector_extension()` and `index_using_clause(...)` so the index matches the deployment's `HINDSIGHT_API_VECTOR_EXTENSION` (`pgvector` / `pgvectorscale` / `vchord`). Since `<prefix>_memory_units` is brand-new and empty during `ensure_bank_storage`, a plain `CREATE INDEX IF NOT EXISTS` inside the provisioning transaction is instant (no `CONCURRENTLY` needed; for `scann`, defer or build once minimum row count is met). No `WHERE bank_id = ...` partial predicate is needed.

### 5.3 Teardown (`drop_bank_storage`)
When deleting a sharded bank, `drop_bank_storage(bank_id)`:
1. Drops the 8 `<prefix>_*` tables in reverse dependency order (`DROP TABLE IF EXISTS "<schema>"."<prefix>_<table>" CASCADE`), reclaiming disk space immediately without dead-tuple bloat or `VACUUM` overhead.
2. Marks the corresponding row in `_omh_pg_bank_sharding.bank_storage_routes` with `backend = 'deleted'` (`table_prefix = NULL`, `synced_core_revision = NULL`) and clears local observability metadata so subsequent recreation re-shards cleanly.

## 6. SQL Execution Layer & Centralized Runtime Seams (`_seams.py`)

`PostgresMemories` (`hindsight_api/engine/memories/postgres.py`) and `engine/memories/pg/` resolve all 8 `STORE_TABLES` through `hindsight_api.engine.schema.fq_store_table` / `fq_store_table_explicit`:
- `postgres.py` + 4 `pg/` modules (`recall.py`, `links.py`, `link_expansion.py`, `entity_resolver.py`) import `fq_store_table` at module scope;
- `DataAccessOps._get_mu_table()` (`engine/db/ops.py`) and `PostgreSQLOps.bulk_insert_links()` (`engine/db/ops_postgresql.py`) import `from ..schema import fq_store_table` dynamically at call time.

Without modifying `upstream/hindsight/` (and without copying upstream SQL modules), `pg-bank-sharding` subclasses `PostgresMemories` directly and isolates pre-[#7072](https://github.com/vectorize-io/hindsight/issues/7072) runtime seams inside `_seams.py` with fail-fast startup contract verification (`verify_seam_contracts()`):

1. **`ContextVar`-scoped `fq_store_table` / `fq_store_table_explicit` (`_seams.py`)**:
   - Rewrites `table_name in STORE_TABLES` to `"<schema>"."<prefix>_<table>"` whenever `_active_shard_prefix` is set, leaving all 21 control-plane tables untouched.
   - Automatically discovers and rebinds `postgres` and every `hindsight_api.engine.memories.pg.*` submodule via `pkgutil.iter_modules`.
2. **Automatic `PostgresMemories` method wrapping (`memories.py`)**:
   - Wraps inherited `PostgresMemories` coroutine and async-generator methods accepting `bank_id` so each call resolves `(schema, bank_id)` on `conn` / `backend` and enters `shard_route_scope` (with async generators scoping each `__anext__()` step so interleaved iteration never leaks `ContextVar` state across `yield`).
   - Provides `ShardedEntityResolver(EntityResolver)` isolating `_pending_stats` and `_pending_cooccurrences` per `(task_id, schema, bank_id, lease_id)` bucket.
   - Overrides `list_bank_rows`, `bank_page_rows`, `bank_fact_counts`, `count_consolidation_backlog`, `count_consolidation_failed`, `create_bank_vector_indexes`, `capped_memory_counts`, and nullable-`bank_id` lookups (`locate_memory`, `locate_memories`, `get_chunk_row`, `delete_memory`).
3. **Targeted non-SQL-table lifecycle seams (`_seams.py`)**:
   - `bm25_term_selection`: routes `pg_stats` document-frequency lookups for `"memory_units"` to `"<prefix>_memory_units"`.
   - `vector_index_health.plan_bank_vector_indexes`: returns an empty `BankIndexPlan` for sharded banks so neither write-time checks nor `repair-bank` create partial vector indexes on shared `memory_units`.
   - `MemoryEngine.delete_bank`: invokes `drop_bank_storage(bank_id)` post-commit on full bank deletion (`delete_bank_profile=True` and `fact_type is None`) so all 8 `<prefix>_*` tables are dropped immediately.
   - `MaintenanceLoop._run_reconcile`: schedules background consolidation for sharded banks with unconsolidated facts.
4. **Post-[#7072](https://github.com/vectorize-io/hindsight/issues/7072) convergence**:
   - Once upstream lands native first-class hooks in `#7072`, `_seams.py` can be deleted directly while keeping `router.py`, `ddl.py`, `upgrade.py`, `cli.py`, and `ShardedPostgresMemories` intact.

## 7. Rolling Schema Upgrades (3-Stage Evolution & Template-Diff Auto-Sync)

Both the extension's own metadata table (`_omh_pg_bank_sharding.bank_storage_routes`) and the dynamic per-bank `<prefix>_*` shard tables evolve through a strict 3-stage pipeline (`Core Alembic → Extension Alembic → Shard Evolution`) enforced identically in `hindsight-api` startup (`run_migrations_and_sync`) and CLI (`pg-bank-sharding-admin migrate` / `hindsight-admin run-db-migration`):

1. **Stage 1 — Core Alembic (`"<tenant_schema>".alembic_version`)**: Upgrades the 8 shared template tables inside each tenant schema to the latest upstream head. `_get_core_alembic_revision()` reads all rows ordered by `version_num` (joined by `,` if multiple branches exist) so revision anchors remain deterministic even if a third-party native extension shares core `alembic_version`.
2. **Stage 2 — Extension Self-Managed Alembic (`_omh_pg_bank_sharding.alembic_version_ext_pg_bank_sharding`)**: Inside `MANIFEST.migration_hook` (`pg_bank_sharding.upgrade:run_migrations_and_sync`, mutually exclusive with `migration_versions`), first invokes `await run_extension_migrations(...)` against the core PostgreSQL database (or same-DB `EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL`) using the shared `_alembic_env` and `(0x4F4D48, objid)` advisory lock. This ensures any new route-tracking columns (such as `0002_add_shard_schema_version`) exist before Stage 3 runs.
3. **Stage 3 — Per-Bank Shard Evolution (`ShardStep` + Template-Diff)**:
   - Reconciles non-default embedding dimensions on empty core `memory_units` and preserves `mental_models` vector indexes.
   - Processes each provisioned `'sharded'` route on `data_conn` in fixed order:
     1. **Ordered `ShardStep`s (`shard_steps.py`)**: Executes any step with `step.version > route.shard_schema_version` strictly in `1..N` order, persisting `shard_schema_version` immediately after each step for per-bank, per-step resumability. Newly created (or tombstone-revived) banks are stamped with `latest_shard_schema_version()` at route allocation time so they never replay historical steps.
     2. **Template-diff DDL sweep**: Skipped in $O(1)$ when `steps_applied == 0`, `synced_core_revision == core_revision`, and vector dimension matches. Otherwise inspects `pg_attribute`, `pg_attrdef`, `pg_constraint`, and `pg_index` comparing `"<schema>"."<table>"` against `"<schema>"."<prefix>_<table>"` to idempotently add new columns (including defaults and `GENERATED` columns), widen `varchar(N) -> text`, and add missing constraints and non-vector indexes (`CREATE INDEX CONCURRENTLY IF NOT EXISTS` on autocommit connections), then stamps `synced_core_revision`.
4. **Explicit Template-Diff Boundaries (When a `ShardStep` or CLI Migration Is Required)**:
   Template-diff is intentionally an **additive DDL synchronizer**, not a general DML migration runner. It does **not** automatically handle:
   - **Data backfills or column renames** (`UPDATE` over historical shard rows, `RENAME COLUMN`);
   - **Column drops, non-`varchar -> text` type changes, or in-place column attribute edits** (`DROP COLUMN`, `int -> bigint`, changing existing `DEFAULT`/`NOT NULL`/`GENERATED` expressions; new `NOT NULL` columns without a `DEFAULT` are added nullable to protect populated shards);
   - **Dropped or in-place modified constraints/indexes and non-internal triggers** (or new `UNIQUE`/`CHECK` constraints violated by existing rows);
   - **Changes outside the fixed 8 `STORE_TABLES`** (adding/renaming a 9th sharded table requires updating `SHARD_TABLE_ORDER` and SQL adapters);
   - **Vector dimension or FTS backend changes on populated shards** (must use online `pg-bank-sharding-admin reembed` / rebuild).
5. **CI Schema Evolution Gates**:
   - **Upstream audit baseline (`test_shard_evolution_and_parity.py`)**: Pins `VERIFIED_UPSTREAM_ALEMBIC_HEADS` and asserts `set(SHARD_TABLE_ORDER) == set(STORE_TABLES)`. Any new upstream Alembic revision fails CI immediately and prints the newly added migration files for audit before advancing the baseline.
   - **Full PostgreSQL `pg_catalog` parity & interleaved upgrade matrix (`test_shard_evolution_and_parity.py`)**: Runs all upstream core migrations on real PG, asserts two-way `pg_catalog` parity (columns, constraints, indexes, vector index, non-internal triggers) across all 8 shard tables, and exercises extension-only (`0001 -> 0002` and extension-only `ShardStep`), core+extension combined leapfrog, born-at-latest new banks, mid-way step failure resumption, and tombstone recreation.
   - **Extension Alembic hygiene (`scripts/check_extension_hygiene.py --migration-hygiene`)**: Enforces isolated `alembic_version_ext_*`, zero core FKs, acyclic single-head revision graph, and rolling-safe expand-and-contract `upgrade()`.

## 8. Auxiliary Hooks & Operational Guidelines

1. **Required `PostgresMemories` overrides & aggregations**:
   - Subclass `hindsight_api.engine.memories.postgres.PostgresMemories` (`store_owned = False`, `store_owned_for(bank_id) == False`).
   - Override `list_bank_rows`, `bank_page_rows`, and `bank_fact_counts` for mixed-page `list_banks` rendering across shared and sharded tables.
   - Override `count_consolidation_backlog` / `count_consolidation_failed` and `reconcile_sharded_consolidation` so `engine/maintenance.py` discovers unconsolidated facts across sharded banks.
   - Implement `backend_name_for(bank_id)` (`"pg_bank_sharding:sharded"` for sharded banks, `"postgres"` for shared banks) for observability metrics.
2. **Backup, Restore & `hindsight-admin` CLI Compatibility**:
   - **Backup & Restore (`backup` / `restore`)**: Both operate strictly on static `BACKUP_TABLES` (+ `bank_stats_cache`); `backup` omits `<prefix>_*` and `_omh_pg_bank_sharding.bank_storage_routes`, while `restore` breaks sharded schemas. Use PostgreSQL-native `pg_dump` or physical snapshots/PITR for production backups, and `export-bank` / `import-bank` (`bank_transfer` via `MemoriesExtension`) for portable per-bank transfers.
   - **`hindsight-admin reembed`**: Hardcoded to static `("memory_units", "mental_models")` (`admin/reembed.py`) and ignores `<prefix>_memory_units` shards. Use the extension's per-shard re-embed subcommand (same `embedding_next` + `CONCURRENTLY` strategy per shard) when changing embedding models or dimensions online.
   - **`hindsight-admin rename-bank`**: Scans `<tenant_schema>` tables having a `bank_id` column (which rewrites rows inside `<prefix>_*`) but does **not** update `_omh_pg_bank_sharding.bank_storage_routes`. Reject or run through extension-aware rename handling that updates `bank_storage_routes` in the same operation.
   - **`hindsight-admin run-db-migration`**: Runs core Alembic migrations only and skips `OmhLifecycleBridgeHttpExtension`'s `migration_hook`. Safe when API boots with auto-migration enabled (`run_migrations=True`), whereas deployments setting `HINDSIGHT_API_RUN_MIGRATIONS_ON_STARTUP=false` / `OMH_SKIP_MIGRATIONS=true` with a pre-deploy migration job must invoke the extension migration hook as well.
   - **Extension-loading requirement & two-layer CLI wrapper (`cli.py` + `/app/omh-bin/hindsight-admin`)**: Upstream commands calling `get_memories()` (`export-bank`, `import-bank`, `repair-bank`, `run-db-migration`) require extension expansion via `omh-bootstrap` (running raw `hindsight-admin` without `omh-bootstrap` falls back to `PostgresMemories`, causing `export-bank` to emit empty archives and `repair-bank` to create unwanted partial vector indexes on shared `memory_units`). Expose sharding maintenance subcommands in `pg_bank_sharding` (`cli.py` / `[project.scripts]`) and add a thin `/app/omh-bin/hindsight-admin` wrapper alongside `hindsight-api` and `hindsight-worker` that passes compatible subcommands through `omh-bootstrap`, delegates `run-db-migration` / `rename-bank` / `reembed` cleanly when `pg_bank_sharding` is enabled, and blocks unsafe `backup` / `restore` calls on sharded schemas without modifying `upstream/hindsight/`.
   - **Standalone `hindsight-worker` startup ordering**: `OmhLifecycleBridgeHttpExtension` runs `migration_hook` inside the HTTP API lifespan, whereas `hindsight-worker` does not mount HTTP lifespan hooks. Route lookups in `router.py` should treat a missing `_omh_pg_bank_sharding.bank_storage_routes` relation (e.g., `UndefinedTableError` if a worker boots before the API runs migrations) gracefully as `'shared'` rather than crashing the worker, while production deployments should ensure migrations/API initialize before workers serve traffic.
3. **Companion settings for remaining `shared` banks**:
   - Set `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS` to a positive threshold so small legacy banks on shared `memory_units` do not accumulate unnecessary partial vector indexes.
   - Configure object-store `FileStorage` (S3/GCS/Azure) when attachments are used.
4. **Configuration**:
   - Activated via `OMH_ENABLED_EXTENSIONS=pg_bank_sharding` (mutually exclusive `memories` slot).
   - Proposed env vars:
     - `EXT_PG_BANK_SHARDING_MODE`: `none` (default) | `auto` (`auto` enables pooled rollover and online promotion)
     - `EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL`: optional high-privilege migration URL targeting the same PostgreSQL database

## 9. `oh-my-hindsight` Packaging & Hygiene Contract

### 9.1 Package Layout
```text
extensions/pg-bank-sharding/
├── README.md / README.zh-CN.md
├── DEPLOYMENT.md / DEPLOYMENT.zh-CN.md
├── USAGE.md / USAGE.zh-CN.md
├── DESIGN.md / DESIGN.zh-CN.md
├── pyproject.toml
├── src/pg_bank_sharding/
│   ├── __init__.py          # Exports MANIFEST and ShardedPostgresMemories
│   ├── manifest.py          # ExtensionPackageManifest(id="pg_bank_sharding", ...)
│   ├── _seams.py            # Isolated pre-#7072 runtime seams + fail-fast contract checks
│   ├── router.py            # RouteStore, direct async conn lookup, legacy detection
│   ├── ddl.py               # LIKE template provisioning, intra-group FKs, vector index, drop
│   ├── upgrade.py           # synced_core_revision check, shard steps, dim align, pg_catalog template-diff sync
│   ├── shard_steps.py       # Linear versioned ShardStep registry & VERIFIED_UPSTREAM_ALEMBIC_HEADS audit baseline
│   ├── cli.py               # Extension maintenance CLI (migrate, rename-bank, reembed, repair-vector-indexes)
│   ├── memories.py          # ShardedPostgresMemories(PostgresMemories) + ShardedEntityResolver
│   └── migrations/
│       └── versions/        # Alembic revisions creating _omh_pg_bank_sharding.bank_storage_routes
└── tests/
```

### 9.2 Manifest & CI Gate Rules
- **`pyproject.toml`**: Declare `hindsight-api-slim` (editable path `../../upstream/hindsight/hindsight-api-slim` under `[tool.uv.sources]`) and `hindsight-ext-composite`, and register the entry point:
  ```toml
  [project.entry-points."oh_my_hindsight.extensions"]
  pg_bank_sharding = "pg_bank_sharding:MANIFEST"
  ```
  (`docker/Dockerfile` automatically installs every `extensions/*/` package.)
- **`ExtensionPackageManifest`**: Set `id="pg_bank_sharding"`, `extensions={"memories": "pg_bank_sharding:ShardedPostgresMemories"}`, `migration_schema="_omh_pg_bank_sharding"`, `migration_hook="pg_bank_sharding.upgrade:run_migrations_and_sync"`, `has_ui=False`. **Omit `migration_versions` and `migration_script_location`** (which are mutually exclusive with `migration_hook` in `ExtensionPackageManifest`); instead pass `version_locations` directly to `run_extension_migrations(...)` inside `run_migrations_and_sync`.
- **Shared extension infrastructure (`hindsight-ext-composite`)**: `hindsight-ext-composite` is the shared extension infrastructure across all `extensions/*` packages (`scripts/check_extension_hygiene.py` explicitly allows importing `hindsight_ext_composite`). Do **not** ship a custom Alembic `env.py`, `alembic.ini`, or advisory-lock wrapper—reuse `ExtensionPackageManifest`, `omh-bootstrap`, `OmhLifecycleBridgeHttpExtension`, and `run_extension_migrations()` directly.
- **Hygiene rules enforced by `scripts/check_extension_hygiene.py` & `scripts/check-extension-manifests.py`**:
  1. `ShardedPostgresMemories.alembic_version_locations()` **must return `[]`** (migrations run solely through `OmhLifecycleBridgeHttpExtension` using `alembic_version_ext_pg_bank_sharding`).
  2. Every Alembic revision file under `migrations/versions/` must define synchronous top-level `upgrade()` and `downgrade()`, never execute `COMMIT`, and wrap any `CONCURRENTLY` DDL in `with op.get_context().autocommit_block():`.
  3. Never emit SQL `REFERENCES` targeting any core table (`banks`, `documents`, `memory_units`, etc.).
  4. Never import other domain extensions across `extensions/*` (only `hindsight_ext_composite` is permitted).

## 10. Verification & Acceptance Plan

Tests under `extensions/pg-bank-sharding/tests/` run against real PostgreSQL (`pg0-embedded` or `OMH_TEST_POSTGRES_URL`) using upstream's deterministic `mock` LLM provider (`memory_llm_provider="mock"`) and lightweight deterministic `FakeEmbeddings` / `FakeCrossEncoder` (requiring zero external LLM/embedding API keys or heavy ML downloads in slim CI), and cover:
1. **Legacy preservation**: Pre-existing bank created before extension activation remains `backend = 'shared'` even under `EXT_PG_BANK_SHARDING_MODE=auto`, and continues reading/writing shared tables.
2. **Sharded provisioning & concurrency**: Concurrent `ensure_bank_storage` calls for the same new `bank_id` create the 8 `<prefix>_*` tables cleanly with intra-group `ON DELETE CASCADE` FKs, a full-table vector index, zero FK to `banks`, and zero partial indexes added to shared `memory_units`.
3. **End-to-end memory lifecycle on sharded banks**: Native SQL retain & delta-retain → 4-arm `recall_unified` (semantic, BM25, graph, temporal) → `count_consolidation_backlog` & consolidation → native PostgreSQL `mental_models` & `reflect` → `apply_edit`, `invalidate_memory`, `restore_memory` → single-unit delete & attachment sweep → `bank_transfer` (`stream_export_bank` / `import_bank_async`) → `delete_bank` (`drop_bank_storage` drops all 8 tables and marks route `'deleted'`).
4. **Non-default embedding dimensions**: Run provisioning and `migration_hook` with a non-default dimension (e.g. `FakeEmbeddings(dimension=768)`) under `store_owned = False` to verify empty template `memory_units` and `<prefix>_memory_units` align to `vector(768)`, `mental_models` retains its vector index, and populated dimension mismatches return `StoreWriteUnavailable` (HTTP 503).
5. **Mixed-tenant, multi-tenant, dual-process & ASGI lifecycle resilience**: Mixed `list_banks` (`shared` + `sharded` in one tenant) reports accurate `fact_count` / `last_write_at` / `last_document_at`; identical `bank_id` values in two tenant schemas resolve to independent routes and tables; dual independent `ShardedPostgresMemories` / `RouteStore` instances verify cross-process direct routing, `to_regclass` open-transaction safety before API migrations, lazy pool init under `pg0://`, and ASGI HTTP lifecycle execution (`OmhLifecycleBridgeHttpExtension` / `migration_hook`).
6. **Rolling schema upgrade**: Alter a core template table (e.g., add column + index + bump `alembic_version`), run template-diff sync, verify `<prefix>_*` receives the new column/index and subsequent runs short-circuit via `synced_core_revision`.
7. **Repository CI gates pass**:
   - `uv run pytest` in `extensions/pg-bank-sharding`
   - `python3 scripts/check-extension-manifests.py`
   - `python3 scripts/check_extension_hygiene.py`
   - `bash ci/audit-non-invasive.sh`

## 11. Scope & Upstream [#7072](https://github.com/vectorize-io/hindsight/issues/7072) Convergence

- **Zero vendored upstream SQL**: Subclassing `PostgresMemories` with `_seams.py` eliminates the entire vendored `_pg_sharded/` SQL copy, `ShardedRetainSession`, `store_owned` page/document shims, and `psycopg2` sync route threadpools while keeping `upstream/hindsight/` 100% untouched.
- **After upstream `#7072` lands**: Once upstream exposes native async table-resolution and shared-table hooks directly on `PostgresMemories`, `_seams.py` (~200 lines) is removed in place with zero changes to routing metadata, shard DDL, or schema evolution.


## Online promotion and recovery

When `EXT_PG_BANK_SHARDING_MODE=auto` is enabled, small banks start shared. Active `memory_units` below 10k use exact B-tree filtering/top-N distance sorting when the native vector minimum is set; 10k–500k can use native partial HNSW; at 500k the extension promotes to dedicated full-table HNSW. Set `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS=10000` for those native tiers. These counts exclude archived facts and child edges.

| Setting | Default | Behavior |
| --- | --- | --- |
| `EXT_PG_BANK_SHARDING_MODE` | `none` | Default `none` disables automatic rollover and online promotion while honoring existing routes and the current active shared pool (native `pool 0` or an active `pool_NNNN`); set `auto` for automatic pooled rollover + online promotion |
| `EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS` | `500000` | Two capped active-row samples at least 10 minutes apart; `0` disables threshold admission |
| `EXT_PG_BANK_SHARDING_MAX_CONCURRENT_MIGRATIONS` | `1` | Cluster session advisory slots held for all expensive manual/automatic/recovery work |
| `EXT_PG_BANK_SHARDING_MAX_TABLE_GROUPS` | `2000` | Unified table-group capacity cap (1 group = 8 `STORE_TABLES`) across dedicated shards + reserved promotions + active/sealed rollover pools; manual promotion/`seal-pool` warns and may exceed it |

```sh
pg-bank-sharding-admin promote-bank customer-a --schema public --dry-run
pg-bank-sharding-admin promote-bank customer-a --schema public
pg-bank-sharding-admin sharding-status --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_shared --schema public
pg-bank-sharding-admin set-bank-policy customer-a inherit --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_sharded --schema public
```

Dry-run reports all eight row counts and shared-relation size estimates without creating a job or shadow table. `inherit` (default) follows global `EXT_PG_BANK_SHARDING_MODE`; `pinned_shared` prevents promotion (change policy explicitly before manual promotion); `pinned_sharded` is durable promotion intent even with threshold 0 or mode `none`. Setting `pinned_shared` on a published shard rejects: promotion is one-way. There is no online demotion; retirement drops the shard, and portable export/delete/import is the offline fallback.

The durable states are `preparing → backfilling → catching_up → cutting_over → cleaning_up → idle`; `failed` exposes error/backoff and any incomplete teardown. The worker runs through the store's initialize/shutdown lifecycle in both APIs and standalone workers, waits for resolved PostgreSQL/migrated metadata, and recovers interrupted jobs in every mode. Failed pre-publication work is aborted from shared authority and backed off (initially 900 seconds). After publication, recovery only resumes forward cleanup. Status exposes policy, pending intent, phase, errors, backoff and reserved capacity. Temporary CLI stores do not start a threshold scan. Keep cap settings identical across replicas.

### Coordination and deployment contract

Upgrade and restart **every API and worker node** with protection-aware code before admitting promotion; direct route lookups alone cannot fence an old binary. Data and migration URLs must resolve to the same ordinary PostgreSQL endpoint/database (routing metadata lives in `_omh_pg_bank_sharding` inside the same database). Direct/session-affine PostgreSQL connections are required for advisory session leases. Transaction-only pooling and ambiguous proxy/alias discovery are outside this deployment contract.

A logical operation holds a shared bank lease before route selection through all its connections, transactions, joined parallel branches and final buffer flush. Direct transactional store calls also take a native shared transaction advisory lock that lasts through the real outer commit/rollback. A fresh operation reads the committed route after acquiring protection, bypassing any stale checkout memo. Streams retain a lease until exhaustion/close/cancellation and scope ContextVars only during iteration steps. Direct entity buffers retain their lease until flush/discard. Already-open repeatable-read/serializable snapshots are rejected for routed access; use native READ COMMITTED and retry at a fresh boundary.

Delete and rename acquire ownership before sorted exclusive bank fences and core row locks. Full deletion cleans migration artifacts before recreation; rename requires neither key to be migrating. Ordinary shard maintenance coordinates through the same ownership namespace. Long requests/readers defer cutover instead of being killed; exclusive acquisition and publication have separate five-second budgets and affect only that bank.

### Promotion lifecycle & phase-by-phase protocol

```mermaid
flowchart TD
    S0["1. preflight() & admission\nValidate topology, cross-bank FKs, maintenance_work_mem warning;\nacquire OWNER + slot + ADMISSION, reserve promotion_prefix"]
    S1["2. prepare() [preparing]\nCreate 8 shadow tables (PK/UNIQUE/CHECK/FK only);\ninstall BEFORE capture triggers with inlined bank_id allowlist;\nbrief FENCE drain"]
    S2["3. copy [backfilling]\n32 MB sequential ctid TID Range Scan direct SQL copy\n(nullable FK target-parent EXISTS + relfilenode guard + synchronous_commit=off)"]
    S3["4. index & analyze [backfilling -> catching_up]\nBulk build 18 non-unique/GIN indexes + non-concurrent HNSW vector index (15min timeout);\nANALYZE (SKIP_LOCKED) all 8 shadow tables"]
    S4["5. verify & drain [catching_up]\nDrain promotion_deltas -> Phase 1 target PK phantom check ->\nPhase 2 source 32 MB ctid full-column EXCEPT (relfilenode guard) -> drain deltas"]
    S5["6. cutover() [cutting_over -> cleaning_up]\nAcquire exclusive FENCE (5s budget), pin schema (ACCESS SHARE NOWAIT),\nreconcile final bounded tail, atomically publish backend='sharded'"]
    S6["7. cleanup() [cleaning_up -> idle]\nShort grace -> detach/shrink triggers -> purge attempt deltas ->\nDROP INDEX CONCURRENTLY native partial HNSW -> 32 MB ctid AIMD delete -> ANALYZE source"]
    DEF["CutoverDeferred\nKeep capture + certificate;\nretry in 60s"]
    FAIL["Pre-publication abort [failed]\nDetach triggers, purge deltas,\nDROP shadow tables, backoff 60s/900s"]

    S0 --> S1 --> S2 --> S3 --> S4 --> S5 --> S6
    S5 -->|"Tail/lock budget exceeded"| DEF
    DEF --> S4
    S1 -.->|"Error before cutover"| FAIL
    S2 -.->|"Error before cutover"| FAIL
    S3 -.->|"Error before cutover"| FAIL
    S4 -.->|"Error before cutover"| FAIL
```

| Phase (`migration_state`) | Core Operations | Concurrency & Locking Boundary | Failure / Crash Recovery |
| --- | --- | --- | --- |
| **1. Preflight & Admission** (`preparing`) | Validate single-DB topology, no cross-bank FKs, warn if `maintenance_work_mem <= 64MB`; reserve unique `promotion_prefix` and `attempt_id` | Session advisory locks (`OWNER`, `SLOTS`, `ADMISSION`); zero table locks | Rejects cleanly before creating any shadow tables or triggers |
| **2. Prepare** (`preparing`) | Clone 8 shadow tables (PK/UNIQUE/CHECK/intra-group FK only; defer non-unique/GIN & vector indexes); install/update BEFORE capture triggers with inlined active-bank allowlist | `ddl()` uses `50ms` `lock_timeout` + 5s jittered retry + best-effort cancel of blocking regular `autovacuum` (never wraparound); brief `FENCE` drains in-flight writes | Aborts safely from shared authority (`60s` backoff on DDL lock timeout, `900s` otherwise) |
| **3. Historical Copy** (`backfilling`) | Direct 32 MB `ctid` block `INSERT ... SELECT ... ON CONFLICT DO NOTHING` (`_copy_block`) with nullable FK target-parent `EXISTS` guards, `SET LOCAL synchronous_commit = off`, and `relfilenode` rewrite check; sync identity sequences | Zero `FOR SHARE` row locks on source; concurrent writes continue normally and record dirty PKs in `promotion_deltas` | Checkpointed per `(table, block, relfilenode)`; restarts from block 0 if `relfilenode` changes; pre-cutover failure aborts cleanly |
| **4. Index & Analyze** (`backfilling → catching_up`) | Bulk build deferred non-unique/GIN indexes and non-concurrent HNSW vector index on private shadow tables (`15min` `statement_timeout`), then `ANALYZE (SKIP_LOCKED)` all 8 shadow tables | Operates exclusively on unrouted shadow tables; zero locks on shared source tables | Timeout/error aborts attempt and drops shadow tables (shared route stays authoritative) |
| **5. Verify & Drain** (`catching_up`) | Drain `promotion_deltas`; Phase 1 walks target PK pages with source PK-only `NOT EXISTS` for phantoms; Phase 2 scans source 32 MB `ctid` blocks with full-column `EXCEPT` (`relfilenode` guard); drain deltas again | Read-only fast-path skips `reconcile()` when rows match; concurrent writes keep flowing into `promotion_deltas` | Checkpointed per phase/cursor/block; `relfilenode` change restarts Phase 2 from block 0 |
| **6. Cutover** (`cutting_over → cleaning_up`) | Acquire exclusive bank `FENCE` (5s budget), pin schemas with `ACCESS SHARE NOWAIT`, verify schema signature + index readiness, reconcile final bounded delta tail, atomically switch `backend='sharded'` and `table_prefix=promotion_prefix` | Blocks only the target bank briefly (~50ms in practice); never kills long readers — defers with `CutoverDeferred` (60s retry) if budget exceeded | Atomic single transaction: either commits into `cleaning_up` (point of no return) or leaves `shared` authoritative |
| **7. Cleanup** (`cleaning_up → idle`) | Wait brief stability grace; detach/shrink triggers; delete attempt deltas; drop verified native partial HNSW indexes via non-transactional `ddl()` (`DROP INDEX CONCURRENTLY`); delete shared rows via 32 MB `ctid` AIMD batches (`relfilenode` guard); `ANALYZE (SKIP_LOCKED)` source | Non-blocking `50ms` lock timeout + `5s` statement timeout with AIMD batch halving/ramping so unrelated shared-table traffic stays responsive | Forward-only resumable recovery: never rolls back after cutover; worker resumes remaining cleanup automatically |

### CDC correctness, ctid scans, and cleanup

Before admitting promotion, `preflight()` verifies there are no cross-bank FK edges and emits a read-only warning (without modifying session memory) when `maintenance_work_mem <= 64MB`. All eight source tables get on-demand BEFORE capture triggers whose generated PL/pgSQL function inlines the active migrating `bank_id` allowlist so writes to unrelated shared banks short-circuit immediately with zero ledger overhead. Each trigger DDL transaction uses a `50ms` lock timeout, bounded jittered retry within a 5-second budget, and best-effort `pg_cancel_backend()` against blocking regular `autovacuum` workers (never canceling `to prevent wraparound` vacuums, and degrading gracefully if the role lacks `pg_signal_backend`). A brief bank fence drains operations crossing installation before historical copy starts. Parent BEFORE triggers record child keys with the OLD bank while the parent exists, including actual cascade paths for `unit_entities` and `entity_cooccurrences` without `bank_id`.

During `prepare()`, shadow tables are provisioned with PK/UNIQUE/CHECK/intra-group FK constraints only, deferring non-unique/GIN secondary indexes and the vector index until bulk loading completes. Historical copy (`_copy_table`) scans each source table sequentially in 32 MB `ctid` `TID Range Scan` blocks and executes direct `INSERT ... SELECT ... ON CONFLICT DO NOTHING` (`_copy_block`) with `SET LOCAL synchronous_commit = off` and nullable FK target-parent `EXISTS` guards (avoiding Python PK round-trips, source `FOR SHARE` row locks, and FK-violation rollbacks; any concurrent parent/child inserts skipped during copy are captured in `promotion_deltas`). Once all eight tables are copied, non-unique/GIN secondary indexes and the shadow table's full-table vector index are bulk-built non-concurrently under a `15min` `statement_timeout`, followed by `ANALYZE (SKIP_LOCKED)` on all eight target shadow tables so planner statistics are fresh for both verification and immediate post-cutover traffic.

The ledger records **pending dirty keys**, not row images or a sequence watermark. A batch selects visible pending IDs regardless of numeric position, reads current source rows in one REPEATABLE READ snapshot, closes missing FK parents (pruning parents already present in target via `NOT EXISTS`), reconciles active/archive moves, deletes absent target rows in reverse FK order, and upserts parents before children. Native target cascades plus explicit captured child keys handle absent parents without enumerating a popular entity's whole graph. Exactly the selected IDs are deleted in the same transaction as target changes: late lower IDs and rollback gaps cannot be skipped, and replay/ack crashes roll back together. Generated columns are excluded from writes; PK and unique/expression keys come from PostgreSQL catalogs.

Verification (`_verify_table`) certifies all eight tables in two phases before draining deltas again:
1. **Phase 1 (target phantom check)**: Walks small target PK pages via `LATERAL` cursor pushdown and runs a source PK-only `NOT EXISTS` check (avoiding random reads against large shared heap tables), invoking `reconcile()` only for phantom target rows deleted from source.
2. **Phase 2 (source sequential `ctid` `EXCEPT` sweep)**: Sequentially scans source blocks in 32 MB `ctid` ranges to detect both missing target rows and full-column `EXCEPT` mismatches in one pass, invoking `reconcile()` only when discrepancies exist.

All three `ctid` block-range scanners (`_copy_table`, `_verify_source_blocks`, and `_cleanup_table`) record `pg_class.relfilenode` before scanning and re-verify it on resume and pass completion; if a physical table rewrite (`VACUUM FULL` / `CLUSTER`) changes `relfilenode` mid-scan, the scanner automatically resets to `block = 0` and re-scans so unmodified rows cannot be skipped. This equality certificate plus ongoing capture permits final validation of only the bounded dirty tail. Under the exclusive fence, a fresh transaction reconciles/acknowledges the tail and atomically publishes route plus `cleaning_up`; it commits before unlocking. Tail/budget failures keep shared authoritative and retry. A healthy budget deferral persists capture and the completed certificate for the same-prefix retry; an interrupted uncheckpointed pre-publication owner is conservatively aborted.

Cleanup is idempotent and resumable: short stability check, remove or shrink triggers only when no sibling job captures, purge only this attempt's deltas, drop verified native bank partial vector indexes via non-transactional `ddl()` (`DROP INDEX CONCURRENTLY` with `50ms` lock timeout, `5s` statement timeout, bounded retry, and regular `autovacuum` yield), delete shared rows in reverse FK order via 32 MB `ctid` block-range scans and AIMD `DELETE WHERE ctid = ANY(...)` batches (with empty-table `EXISTS` fast-path and `relfilenode` rewrite guard), then `ANALYZE (SKIP_LOCKED)` on source tables. No shared ledger TRUNCATE, VACUUM FULL, automatic VACUUM or REINDEX. Control-plane tables stay in the tenant schema.

## Forward-Only Pooled Rollover in `auto` Mode (Issue #67)

> **Status**: Implemented. Delivered non-invasively in `extensions/pg-bank-sharding` via isolated runtime seams (`_vector_indexes.py` + `_seams.py`), with clean seam removal once upstream exposes native table-aware `vector_index_health` hooks ([#7072](https://github.com/vectorize-io/hindsight/issues/7072)).

### 1. Problem Essence & Minimal Invariants

Controlled PostgreSQL 17.12 & 18.7 benchmarks ([partial-index scaling report](benchmarks/partial-index-scaling/reports/2026-12-09-pg17-pg18-partial-index-cliff.md)) established that multi-bank degradation on shared `memory_units` is driven by **per-table index count**, not row count:

1. **Planning VFD LRU thrashing**: PostgreSQL inspects every index on `memory_units` (`get_relation_info()` -> `RelationGetNumberOfBlocks()` -> `lseek(SEEK_END)`) independently for every table reference (~22–25 RTEs per default 4-arm recall with `statement_cache_size = 0`). Crossing `min(RLIMIT_NOFILE, max_files_per_process)` (~250 indexed banks on Linux default `max_files_per_process = 1000` after ~150–250 fixed FDs) drops VFD LRU hit rate from 100% to 0%, causing a **2.0×** planning cliff on Linux VFS (**14–15×** on macOS APFS).
2. **Lock-table exhaustion (`#3485`)**: Locking every index on `memory_units` exhausts default 6,400 lock slots past ~2,100 indexed banks, breaking both queries and `DELETE bank`.
3. **1-to-1 per-bank sharding ceiling**: Giving every small/medium bank its own 8 tables multiplies `pg_class` entries (~45–50 relations/bank), limiting single-instance deployments to ~1,000–2,000 sharded banks.

Therefore, `auto` mode solves high bank-count tenants with **two strictly orthogonal dimensions** and zero cross-coupling:

- **Width cap (`EXT_PG_BANK_SHARDING_POOL_MAX_BANKS`, default `200`; `0` disables)**: Caps live banks admitted into the active shared pool before irreversibly sealing it and opening the next `pool_NNNN_*` bucket (`O(1)` zero-copy rollover). Every pool reuses `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS > 0` so small banks stay index-free while capping worst-case per-table partial vector indexes at `<= 600` (immune to cohort growth).
- **Depth cap (`EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS`, default `500000`; `0` disables)**: Any elephant bank in `pool 0` or `pool_NNNN` promotes online (1 hop) into a dedicated `bank_<hex>_*` shard with a single full-table vector index.

**Explicit Occam's-razor exclusions**:
- No new `mode = pooled` (integrated into `auto`; disabled via `pool_max_banks = 0`).
- No pool-level row-count rollover cap (e.g., 5M rows) or anti-inversion checks; `200 × 500k` naturally bounds pool size.
- No cross-pool rebalancing (`pool_A -> pool_B`, #72 closed as not planned) and no `dedicated -> pool` demotion.
- No background standby pre-provisioning state machine: cloning 8 empty tables (`CREATE TABLE LIKE` without HNSW) takes ~20–40ms and runs only once per 200 newly created banks.
- `storage_buckets` tracks **only shared pools** (`pool 0` + `pool_NNNN`), never duplicating dedicated `bank_<hex>` rows already tracked 1:1 in `bank_storage_routes`.

### 2. Three-Tier Storage Model & Acyclic Lifecycle DAG

| Tier | Table Naming | `bank_storage_routes.backend` | Tracked in `storage_buckets` | Vector Index Strategy | Lifecycle |
| :--- | :--- | :--- | :---: | :--- | :--- |
| **Native shared (`pool 0`)** | `memory_units`, … (`table_prefix IS NULL`) | `'shared'` | Yes (`table_prefix = ''`) | Per-bank partial (`VECTOR_INDEX_MIN_ROWS`) | Default initial active pool; seals when full; **never dropped** |
| **Rollover pool (`pool_1..N`)** | `pool_NNNN_memory_units`, … | `'pooled'` | Yes (`table_prefix = 'pool_NNNN'`) | Per-bank partial (`VECTOR_INDEX_MIN_ROWS`) | Auto-provisioned `<= pool_max_banks` live banks; GC'd when sealed & empty |
| **Dedicated elephant shard** | `bank_<8_hex>_memory_units`, … | `'sharded'` | No (1:1 in `bank_storage_routes`) | Single full-table vector index | Terminal per-bank isolation; `DROP TABLE CASCADE` on bank delete |

```mermaid
flowchart LR
    subgraph Admission["Shared Pools (O(1) Zero-Copy Rollover)"]
        direction LR
        P0["pool 0 (native shared)<br/>backend = 'shared'"]
        P1["pool_0001 (sealed)<br/>backend = 'pooled'"]
        PN["pool_N (active)<br/>backend = 'pooled'"]
        P0 -.->|"live banks >= pool_max_banks<br/>Seal P0 + Open P1 (0 copy)"| P1
        P1 -.->|"live banks >= pool_max_banks<br/>Seal P1 + Open PN (0 copy)"| PN
    end

    subgraph Terminal["Terminal States (No Outgoing Data Migration)"]
        direction TB
        Ded["Dedicated Shard<br/>bank_hex_* (backend = 'sharded')"]
        GC["Dropped Empty Pool<br/>(sealed pool_1..N only; never pool 0)"]
    end

    P0 ==>|"Online Promote<br/>single bank >= promote_min_rows"| Ded
    P1 ==>|"Online Promote<br/>single bank >= promote_min_rows"| Ded
    PN ==>|"Online Promote<br/>single bank >= promote_min_rows"| Ded
    P1 -.->|"sealed AND 0 live/cleaning banks"| GC
```

### 3. Metadata Schema (`0004_pooled_rollover.py`) & `BankRoute` Semantics

#### 3.1 `storage_buckets` & `bank_storage_routes` Extensions

```sql
CREATE TABLE IF NOT EXISTS _omh_pg_bank_sharding.storage_buckets (
    tenant_schema         TEXT NOT NULL,
    table_prefix          TEXT NOT NULL,  -- '' = native pool 0; 'pool_0001'.. = rollover pools
    state                 TEXT NOT NULL CHECK (state IN ('active', 'sealed', 'dropping', 'dropped')),
    synced_core_revision  TEXT,
    shard_schema_version  INTEGER NOT NULL DEFAULT 0,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    sealed_at             TIMESTAMPTZ,
    dropped_at            TIMESTAMPTZ,
    PRIMARY KEY (tenant_schema, table_prefix)
);

-- Database-enforced invariant: at most one active shared pool per tenant schema.
CREATE UNIQUE INDEX storage_buckets_one_active_per_tenant
    ON _omh_pg_bank_sharding.storage_buckets (tenant_schema)
    WHERE state = 'active';
```

Expand-and-contract updates to `_omh_pg_bank_sharding.bank_storage_routes`:
1. Widen `backend` check constraint to `IN ('shared', 'pooled', 'sharded', 'deleted')` (distinct `'pooled'` value prevents rolling-upgrade confusion with dedicated `'sharded'` teardown).
2. Replace global `UNIQUE (tenant_schema, table_prefix)` with a partial unique index scoped to dedicated shards (`WHERE backend = 'sharded' AND table_prefix IS NOT NULL`), allowing up to `pool_max_banks` `'pooled'` rows to share one `pool_NNNN` prefix.
3. Update `bank_storage_reserved_prefix` to index `COALESCE(CASE WHEN backend = 'sharded' THEN table_prefix END, promotion_prefix)` so `promotion_prefix` remains unique against dedicated prefixes and sibling promotions without colliding with shared `pool_NNNN` rows.
4. Add `promotion_source_prefix TEXT` (set to `COALESCE(table_prefix, '')` at promotion admission and cleared at end of `cleanup()`/`abort()`), ensuring crash-resumable cleanup knows the exact source pool (`''` vs `'pool_NNNN'`) and preventing empty-pool GC from dropping a bucket while a promoted bank is still in `cleaning_up`.
5. Add index `bank_storage_routes_pool_members_idx (tenant_schema, table_prefix, bank_id) WHERE backend IN ('shared', 'pooled')` for fast per-pool live-bank counting and bucket-grouped queries.

Pool prefix allocation generates strictly monotonic `pool_0001`, `pool_0002`, … (`<= 11` chars even past `pool_999999`, keeping all prefixed constraint/index names `<= 58 <= 63` bytes). Because `dropped` rows are retained in `storage_buckets`, historical `pool_NNNN` prefixes are never reused.

#### 3.2 Orthogonal `BankRoute` Properties

Replace overloaded `BankRoute.is_sharded` checks with explicit orthogonal properties:
- `has_prefix`: `backend in ('pooled', 'sharded') and bool(table_prefix)` — controls SQL table rewriting (`_scoped_bank_route`, `fq_store_table`, `ShardedEntityResolver`).
- `is_dedicated`: `backend == 'sharded' and bool(table_prefix)` — owns 8 exclusive tables + single full-table vector index; `DROP TABLE CASCADE` on full bank delete; skips per-bank partial vector indexes.
- `is_pooled`: `backend == 'pooled' and bool(table_prefix)` — shares `pool_NNNN_*` tables with sibling banks; deletes rows + partial indexes on bank delete and triggers best-effort empty sealed pool GC.
- `uses_partial_vector_indexes`: `backend in ('shared', 'pooled')` — routes per-bank partial vector index planning/reconcile/rename to `memory_units` or `pool_NNNN_memory_units`.
- `backend_name_for(bank_id)` emits `"postgres"` (`shared`), `"pg_bank_sharding:pooled"` (`pooled`), or `"pg_bank_sharding:sharded"` (`sharded`).

### 4. Lock Hierarchy, Admission, Capacity Cap & Empty-Pool GC

#### 4.1 Global Lock Hierarchy (`coordination.py`)

Add advisory namespace `BUCKET = 0x4F4D4842` (`'OMHB'`) and enforce a strict global acquisition order to eliminate deadlocks:

```text
OWNER(schema, bank_id)  -->  FENCE(schema, bank_id)  -->  SLOTS(slot)  -->  BUCKET(schema, key)  -->  ADMISSION(0)
```

No holder of `BUCKET` may ever acquire `OWNER`, `FENCE`, or `SLOTS`.

- **Normal per-bank reads/writes** take only shared `FENCE(schema, bank_id)` (zero `BUCKET` lock overhead on the hot path): a pool cannot enter `dropping` while any live bank or active `promotion_source_prefix` references it, and deleting the final bank requires `OWNER` + exclusive `FENCE`.
- **Non-rollover admission** (`mode=none`, or `mode=auto` with `pool_max_banks = 0`, for a brand-new bank) also acquires `BUCKET(schema, 'allocator')` and calls read-only `get_active_bucket(conn, schema)` without seeding `storage_buckets`: if an active `pool_NNNN` exists (opened earlier via `auto` or manual `seal-pool`), the bank is admitted into that `'pooled'` bucket; otherwise it lands in native `'shared'` (`pool 0`). Automatic rollover is never triggered.
- **Rollover admission** (`auto` mode with `pool_max_banks > 0` for a brand-new bank) acquires `BUCKET(schema, 'allocator')`:
  1. Ensures an `active` row exists in `storage_buckets` (seeding `table_prefix = ''` for native `pool 0` on first use).
  2. Counts live `kind = 'memory'` banks in the active bucket (for `pool 0`, counts the union of unrouted `banks WHERE kind = 'memory'` and `'shared'` route rows so legacy pre-sharding banks are respected; for `pool_NNNN`, counts `bank_storage_routes WHERE backend = 'pooled' AND table_prefix = $2`).
  3. If `live_count < pool_max_banks`, admits the bank into the active bucket (`'shared'` if `''`, `'pooled'` if `pool_NNNN`).
  4. If `live_count >= pool_max_banks`, checks capacity (`dedicated_shards + reserved_promotions + live_pools < max_table_groups`):
     - **If capacity cap is reached**: logs a high-severity warning and admits the new bank into the current active pool rather than failing bank creation (preserving write availability while protecting `pg_class` ceiling).
     - **Otherwise**: allocates next `pool_NNNN`, calls `provision_pool_tables()` (clones 8 empty `STORE_TABLES` + intra-group FKs + non-vector indexes, **no full-table vector index**), seals the current bucket (`state = 'sealed'`), inserts `(schema, next_prefix, 'active')`, and commits the new `'pooled'` route atomically.

#### 4.2 Bank Deletion & Empty Sealed Pool GC

- Deleting a `'pooled'` bank runs upstream `purge_bank_rows` (scoped to `pool_NNNN_*`) and `drop_bank_vector_indexes` (`DROP INDEX CONCURRENTLY IF EXISTS {schema}.idx_mu_emb_*`, which is schema-unique by `banks.internal_id`), writes a `'deleted'` tombstone (`table_prefix = NULL`) to prevent split-brain recreation, and then triggers best-effort `try_gc_empty_sealed_pool(schema, pool_prefix)`.
- **GC protocol** (also re-swept by `PromotionWorker._recover_pending()` for crash recovery):
  1. Acquire exclusive `BUCKET(schema, pool_prefix)`.
  2. In one transaction, verify `state = 'sealed'`, `table_prefix <> ''` (never drop native `pool 0`), and `NOT EXISTS` any route with `(backend = 'pooled' AND table_prefix = pool_prefix) OR promotion_source_prefix = pool_prefix`.
  3. Transition `storage_buckets.state = 'dropping'` and commit.
  4. Execute `drop_bank_tables(conn, schema, pool_prefix)` (idempotent reverse-FK `DROP TABLE IF EXISTS ... CASCADE`).
  5. Mark `state = 'dropped', dropped_at = clock_timestamp()`.

### 5. Non-Invasive Partial Vector Index Routing (`_vector_indexes.py` + `_seams.py`)

Because `idx_mu_emb_{suffix}_{uid}` is derived from `banks.internal_id` (UUID prefix), index names are already unique across the entire tenant schema — **no custom partial-index naming scheme is needed for `pool_NNNN_memory_units`**.

Until upstream lands table-aware hooks (`#7072`), `extensions/pg-bank-sharding` isolates all partial-index seams in `_vector_indexes.py` and rebinds them through `_seams.py` (zero edits to `upstream/hindsight/`):
1. `ShardedPostgresMemories.create_bank_vector_indexes`: skip only when `route.is_dedicated`; scope `shard_route_scope` to `pool_NNNN` for `'pooled'` banks so eager creation targets `pool_NNNN_memory_units`.
2. `ShardedPostgresMemories.capped_memory_counts`: return `{}` only when `route.is_dedicated`; query `make_table_resolver(schema, route.table_prefix)("memory_units")` for `'shared'` and `'pooled'` banks.
3. `vector_index_health.plan_bank_vector_indexes`: return an empty plan for `is_dedicated`; for `'pooled'` banks, evaluate `_index_health` against `t.relname = '{pool_prefix}_memory_units'` and return a `_RoutedBankIndexPlan(BankIndexPlan)` carrying `table_name = '{pool_prefix}_memory_units'`.
4. `vector_index_health.apply_bank_index_plan`: when given a `_RoutedBankIndexPlan` with a custom `table_name`, issue `CREATE INDEX CONCURRENTLY IF NOT EXISTS ... ON {qschema}.{qtable} ...`; otherwise delegate directly to `_orig_apply_bank_index_plan`.
5. `vector_index_health.drop_orphaned_bank_indexes`: run upstream cleanup on `memory_units` plus an equivalent catalog sweep over `pool_*_memory_units` for all `active`/`sealed` pools.
6. **Post-`#7072` cleanup**: delete `_vector_indexes.py` and the extra `_seams.py` rebindings with zero schema or metadata migration.

### 6. Generalized Promotion, Bucket-Grouped Queries, Upgrades & CLI

1. **Generalized `Promotion` (`pool 0` or `pool_NNNN` -> fresh `bank_<hex>`)**:
   - Parameterize `source_prefix: str | None` on `Table`, `catalog()`, indirect predicates (`unit_entities`, `entity_cooccurrences`), `preflight()` reembed check, `cleanup()` partial HNSW drop, and `PromotionWorker._evaluate_candidate()`.
   - Scope `trigger_registry` lock (`_advisory_key(schema, f'trigger_registry:{source_prefix or ""}')`), capture function names, and `_active_promotion_banks` queries per source bucket (`promotion_source_prefix = $2`), enabling concurrent promotions from different pools without cross-bucket trigger contention.
   - Persist `promotion_source_prefix` on admission; clear it only at the end of `cleanup()` (and trigger `try_gc_empty_sealed_pool` if `source_prefix` is non-empty) or `abort()`/`cancel_deleted()` (leaving `table_prefix` untouched on pre-cutover abort).
2. **Lock-safe bucket-grouped cross-bank queries (`memories.py`)**:
   - **Never combine multiple `pool_*` tables into one `UNION ALL` statement** (50 pools × 615 indexes = 30,750 locks would immediately blow past default 6,400 lock slots).
   - Group `'pooled'` banks by `table_prefix` and execute **one autocommit `GROUP BY bank_id` statement per pool** for `list_bank_rows`, `bank_page_rows`, `bank_fact_counts`, `count_consolidation_backlog`, `count_consolidation_failed`, and `reconcile_sharded_consolidation` (keeping `UNION ALL` batching only for dedicated `bank_<hex>` shards, which carry ~16 indexes each).
   - Deduplicate `_first_across_shards` (`locate_memory`, `get_chunk_row` with `bank_id=None`) by distinct physical table (`pool 0`, active/sealed `pool_*`, dedicated `bank_*`) instead of scanning `banks` row by row.
3. **Bucket-deduplicated schema evolution (`upgrade.py`)**:
   - Evolve `active`/`sealed` `pool_NNNN` buckets once per bucket under `BUCKET(schema, pool_prefix)` lock, updating `storage_buckets.{synced_core_revision, shard_schema_version}` and never creating a full-table vector index on `pool_NNNN_memory_units`.
4. **Admin CLI (`cli.py`)**:
   - `reembed`: runs core `reembed_schema` inside `core_reembed_only_scope()` (keeping `pool_*` out of core `memory_units` index reconciliation), acquires `OWNER` only for actively migrating banks plus tightly around each dedicated shard, and processes each `pool_NNNN` bucket under `BUCKET` lock using `reconcile_table_bank_vector_indexes` (pre-swap on `embedding_next` and post-swap/resume on `embedding`) rather than building a full-table HNSW index.
   - `rename-bank`: reconcile/rebuild partial vector indexes whenever `route.uses_partial_vector_indexes` (`shared` and `pooled`).
   - `check-backup`: block unsafe `backup`/`restore` whenever `backend IN ('sharded', 'pooled')` or non-dropped `pool_*` buckets exist.
   - `set-bank-policy`: allow `inherit` / `pinned_shared` / `pinned_sharded` on `'pooled'` banks (`pinned_shared` keeps the bank in its pool without auto-promotion).
   - `sharding-status`: add `buckets` summary (`table_prefix`, `state`, `live_banks`, `partial_vector_indexes`, revision/version, `sealed_at`) and breakdown of `capacity_used` (`dedicated_shards`, `reserved_promotions`, `active_and_sealed_pools`).
   - `seal-pool --schema <schema>`: proactively seal the active pool and open the next `pool_NNNN` under `BUCKET(schema, 'allocator')`.

### 7. Rolling Upgrade Contract & Delivery Notes

- **Rollout order**: Upgrade and restart **all API and worker nodes** with `pooled`-aware binaries while keeping `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS=0`; only enable `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS=200` after zero legacy nodes remain (preventing legacy nodes from misrouting `'pooled'` rows to native `memory_units`).
- **Delivery summary**: Delivered as a single cohesive implementation spanning schema migration (`0004_pooled_rollover.py`), `ShardingConfig.pool_max_banks`, orthogonal `BankRoute` properties, `BUCKET` lock hierarchy, `storage_buckets` admission/rollover and empty-pool GC, isolated `_vector_indexes.py` + `_seams.py` partial-index routing, generalized `Promotion` (`source_prefix`) + `PromotionWorker` recovery, lock-safe bucket-grouped cross-bank queries, bucket-deduplicated `upgrade.py`, and full admin CLI (`reembed`, `rename-bank`, `check-backup`, `set-bank-policy`, `sharding-status`, `seal-pool`).

## Multi-Tenant Scan Efficiency & Shared Fence Multiplexing

To prevent connection-pool exhaustion under high request concurrency and eliminate `O(R × S)` background query storms across hundreds/thousands of cold tenant schemas:

1. **Shared `FENCE` lock multiplexing (`coordination.SharedFenceMux`)**:
   - All shared `FENCE` leases within a process multiplex onto **one dedicated PostgreSQL connection** using per-32-bit-key reference counts (calling `pg_try_advisory_lock_shared` only on `0 -> 1` and `pg_advisory_unlock_shared` only on `1 -> 0`, with shared-connection RPCs shielded from per-caller timeouts/cancellations so one aborted caller never disrupts other tasks' active leases).
   - Long-running operations (LLM extraction, embedding, reranking, reflect agent loops) no longer hold one `_coord_pool` connection per concurrent request, eliminating the 32-connection ceiling while preserving identical PG session-level exclusion against exclusive `FENCE` locks (which remain on `_coord_pool`, bounded to `max_size=8`).
2. **Serialized `PromotionWorker` scans & `O(1)` cold-schema pre-filtering (`promotion.py`, `0005_active_routes_partial_idx.py`)**:
   - `PromotionWorker.tick()` opens a short-lived dedicated scanner connection (keeping `_coord_pool` completely free of cold-schema `relcache` entries), acquires non-blocking `SCANNER(0)` strictly for fast discovery/sampling, and releases/closes it before executing long `Promotion.run()` jobs (preserving multi-replica `max_concurrent_migrations > 1` parallelism and immediate recovery).
   - Before probing any tenant's `banks` or `memory_units`, `_prefilter_active_schemas()` executes one lock-free catalog/stats + route-metadata query matching both native `memory_units` and rollover `pool_NNNN_memory_units` (`pg_stat_get_live_tuples`, `reltuples`, `pg_stat_get_tuples_inserted - pg_stat_get_tuples_deleted`, and a lock-free `c.relpages` floor), unioned with `bank_storage_routes` rows having `policy = 'pinned_sharded' OR migration_state <> 'idle'` (backed by partial index `bank_storage_routes_active_work_idx` in `0005_active_routes_partial_idx.py`).
   - `_evaluate_candidate()` performs a read-only check before opening a write transaction and caches below-threshold banks with `threshold_samples == 0` in a bounded `OrderedDict` (max 4,096 entries) for `AUTO_SAMPLE_INTERVAL`, avoiding `bank_storage_routes` row creation/churn on small banks.
3. **Metadata-first background & aggregate pruning (`memories.py`, `upgrade.py`)**:
   - `reconcile_sharded_consolidation()` queries `bank_storage_routes` (`backend = 'sharded'`) and `storage_buckets` once globally before inspecting only schemas that actually have shards/pools (with `SET LOCAL enable_seqscan = off` to keep partial-index plans on observation-heavy tables).
   - `count_consolidation_backlog` / `count_consolidation_failed` short-circuit directly to upstream `super()` for pure-shared schemas (and apply `SET LOCAL enable_seqscan = off` on dedicated shards).
   - `list_bank_rows` takes a single-pass fast path when no migration is active in the schema (re-checking post-read for concurrent promotions), `_overlay_prefixed_watermarks` uses correlated per-bank `MAX(updated_at)` probes on `idx_memory_units_bank_updated_at`, and `upgrade.py` batches `table_exists` / route / bucket lookups once across candidate schemas.
