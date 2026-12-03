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

`pg-bank-sharding` implements a hybrid `MemoriesExtension` router (`ShardedPostgresMemories`) registered via `ExtensionPackageManifest` (`id = "pg_bank_sharding"`).

```mermaid
flowchart TD
    Req["API / Worker Operation (tenant_schema, bank_id)"] --> Router["ShardedPostgresMemories.store_owned_for(bank_id)"]
    Router --> RouteDB[("_omh_pg_bank_sharding.bank_storage_routes")]
    RouteDB -->|"backend = 'shared' (legacy banks)"| Shared["sql_memories() -> {tenant_schema}.memory_units etc."]
    RouteDB -->|"backend = 'sharded' (new banks)"| Sharded["_pg_sharded SQL -> {tenant_schema}.{prefix}_*"]
    Req --> Control["Control-Plane Queries -> {tenant_schema}.banks / async_operations / mental_models"]
```

### Key Hybrid-Router Contract
- **Class attribute `store_owned = False`**: Follows upstream's per-bank router convention (`bank_utils.py`) so mixed schemas holding both shared and sharded banks keep `mental_models` vector/BM25 indexes intact during core `migrations.py` runs.
- **Per-bank `store_owned_for(bank_id)`**:
  - Returns `False` for `'shared'` banks → delegates to core `sql_memories()` (`PostgresMemories`), and core handles per-bank vector indexes according to `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS`.
  - Returns `True` for `'sharded'` banks → skips creating empty partial vector indexes on the shared `memory_units` table and routes all `STORE_TABLES` reads/writes/recalls to `<prefix>_*`.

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
1. **Composite key `(get_current_schema(), bank_id)`**: Because `MemoriesExtension.store_owned_for(bank_id)` does not accept a `schema` parameter, the router resolves the active tenant schema via `hindsight_api.schema_context.get_current_schema()`. Different tenants with identical `bank_id` values (e.g. `default`) remain strictly isolated.
2. **Legacy safety net**:
   - On rollout (or lazily when an unrouted bank is encountered), any `(tenant_schema, bank_id)` already present in `"<tenant_schema>".banks` is recorded as `backend = 'shared'` and never moved.
   - Policy flags (e.g., global enablement, tenant allowlist, or per-customer config) **only decide the assignment of newly created banks**. Changing a policy flag never re-routes an existing bank.
3. **Creation-time atomic lock-in & collision-free prefix allocation**:
   - Hindsight invokes `ensure_bank_storage(bank_id)` **before** inserting into `"<tenant_schema>".banks` (both on explicit `create_bank` and lazy retain creation).
   - For `'sharded'` banks, `ensure_bank_storage(bank_id)` allocates `table_prefix` in a short internal loop without requiring outer request retries:
     1. Generate `candidate = f"bank_{secrets.token_hex(4)}"` and execute `INSERT INTO ... VALUES (...) ON CONFLICT DO NOTHING RETURNING table_prefix`.
     2. If `candidate` is returned, use it and proceed to table creation.
     3. If `None` is returned, run `SELECT table_prefix FROM ... WHERE tenant_schema = $1 AND bank_id = $2`: if a row exists, another concurrent request for the same bank just committed the route (adopt its `table_prefix`); if not, the `UNIQUE (tenant_schema, table_prefix)` constraint collided with another bank—simply continue the loop with a fresh `secrets.token_hex(4)`.
4. **Cross-process routing consistency (API + Worker)**:
   - See [Section 4.3](#43-cross-process-routing-lookup--upstream-7072-transition) for how Phase 1 handles cross-process caching under synchronous `store_owned_for` and how Phase 2 eliminates routing cache state via `#7072`.

### 4.3 Cross-Process Routing Lookup & Upstream `#7072` Transition

Because route assignments live in PostgreSQL (`_omh_pg_bank_sharding.bank_storage_routes`) while upstream currently routes via synchronous `MemoriesExtension.store_owned_for(bank_id) -> bool`, routing lookup evolves across two phases aligned with [Section 6](#6-sql-execution-layer--upstream-transition-path):

- **Phase 1 (Before `#7072` — Bounded In-Process LRU + Configurable Short TTL)**:
  - **Why caching is required in Phase 1**: Under Python `asyncio` + `asyncpg`, synchronous `store_owned_for(bank_id)` cannot `await` PostgreSQL, and upstream calls it across five separate entry points (HTTP, MCP, `hindsight-worker`, `maintenance.py`, and Admin CLI) as well as inside `list_banks`, `create_bank_vector_indexes`, and `delete_bank` *before* entering `MemoriesExtension` async methods. Injecting `ContextVar` state across all entry points without modifying `upstream/hindsight/` is fragile and incomplete.
  - **Design**:
    - Maintain a per-process `OrderedDict` LRU cache keyed on `(tenant_schema, bank_id)` (e.g. `max_entries = 4096`) with a configurable short TTL (`EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS`, default `30.0`, aligned with upstream `DEFAULT_BANK_INFO_CACHE_TTL_SECONDS`; `<= 0` disables retention and falls back on miss to a bounded thread-offloaded sync DB lookup for tests/emergencies).
    - Do **not** run background polling loops or `LISTEN/NOTIFY` (note `asyncpg` pool release executes `UNLISTEN *`).
    - Call `invalidate()` locally on `drop_bank_storage` and route writes, and mark deleted sharded routes with a `'deleted'` tombstone (`table_prefix = NULL`) so concurrent workers recreating a deleted sharded bank never mistake it for a pre-sharding legacy `'shared'` bank.
  - **Operational constraint**: In Phase 1 (before `#7072`), committed `'shared'` routes remain immutable even after `delete_bank` so another pod holding a stale 30s `'shared'` cache entry can never permanently split writes across shared and sharded tables. Reusing an old deleted `'shared'` `bank_id` stays `'shared'` until Phase 2 removes the cross-process cache (prefer fresh/UUID-style `bank_id`s when migrating off shared storage).

- **Phase 2 (Post Upstream [#7072](https://github.com/vectorize-io/hindsight/issues/7072) — Direct Async Lookup on Active `conn`, Cache Removed)**:
  - Once upstream exposes `async def table_resolver_for(bank_id, *, conn=None)` and decouples shared-table assumptions (per-bank vector indexes, `list_banks` aggregation, delete cleanup) from synchronous `store_owned_for(bank_id)`:
    1. **Remove the cross-process LRU/TTL routing cache by default** (`TTL = 0`), eliminating cross-process staleness windows, silent split-brain on delete/recreate, and operational naming constraints.
    2. **Reuse the active `conn` with per-connection/request deduplication**: `table_resolver_for` runs a single primary-key lookup (`PRIMARY KEY (tenant_schema, bank_id)`) on the already-acquired `conn` (zero extra pool `acquire`) and reuses the resolved route within that connection/operation (using batched `WHERE tenant_schema = $1 AND bank_id = ANY($2)` for `list_banks`). Compared to Hindsight's LLM/embedding/4-arm recall latency, one sub-millisecond same-AZ PK lookup is negligible.
    3. **Optional high-RTT opt-in**: Only re-enable `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS > 0` if deployments over high-RTT WAN/cross-AZ PostgreSQL links measure the single per-request PK lookup as a real bottleneck.

## 5. Per-Bank Table Lifecycle (`<prefix>_*`)

### 5.1 Identifier Naming & Bank Association

PostgreSQL enforces a **63-byte limit** on table, index, and constraint identifiers, and `bank_id` may be arbitrary text or later renamed via `hindsight-admin rename-bank`.

1. **Prefix generation (`table_prefix`)**:
   - Each sharded bank is assigned an immutable **13-character** prefix `bank_<8_hex>` via `f"bank_{secrets.token_hex(4)}"` (e.g. `bank_3f8a9c12`), persisted in `bank_storage_routes.table_prefix` under `UNIQUE (tenant_schema, table_prefix)`.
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
2. Marks the corresponding row in `_omh_pg_bank_sharding.bank_storage_routes` with `backend = 'deleted'` (`table_prefix = NULL`, `synced_core_revision = NULL`) and clears the in-process cache entry so subsequent recreation re-shards cleanly.

## 6. SQL Execution Layer & Upstream Transition Path

`PostgresMemories` (`hindsight_api/engine/memories/postgres.py`) and `engine/memories/pg/` already structure most SQL helpers around an injected `fq_table: Callable[[str], str]` parameter, except for a small set of holdouts:
- **12 `pg/` modules already accepting `fq_table`**: `banks.py`, `consolidation.py`, `counts.py`, `curation.py`, `documents.py`, `engine_curation.py`, `expand.py`, `graph.py`, `reads.py`, `retain.py`, `transfer.py`, `writes.py` (plus `admin.py` accepting `fq_table_explicit`).
- **4 `pg/` holdout modules importing `fq_store_table` directly**: `recall.py`, `links.py`, `link_expansion.py`, `entity_resolver.py`.
- **2 `DataAccessOps` methods resolving `memory_units` via `fq_store_table`**: `DataAccessOps._get_mu_table()` (`engine/db/ops.py`, called by `insert_facts_batch`) and `PostgreSQLOps.bulk_insert_links()` (`engine/db/ops_postgresql.py`).

Because `upstream/hindsight/` must remain unmodified:
- **Phase 1 (Current — Full `store_owned` Adapter over PG Shards)**:
  - Delegate `backend = 'shared'` (`store_owned_for(bank_id) == False`) directly to `hindsight_api.engine.memories.sql_memories()`.
  - For `backend = 'sharded'`, because `store_owned_for(bank_id) == True` routes the engine down the store-owned branches (not the SQL `orchestrator.py` path), the adapter (`pg_bank_sharding._pg_sharded`) must implement **both** the SQL table mapping (`resolve_table`) **and** the store-owned contract methods that `PostgresMemories` leaves unimplemented:
    1. **Self-managed `asyncpg` pool & lazy init**: When `store_owned_for == True`, `memory_engine.py` passes `conn=None` into store methods (`yield None`), `create_memories()` passes `context=None` (`self._context` is `None`), and `init_memories()` runs in parallel with `start_pg0()`. Therefore `ShardedPostgresMemories` must **not** connect to PostgreSQL inside `initialize()` and must **lazily initialize** its own `asyncpg` pool on first DB access (resolving `EXT_PG_BANK_SHARDING_DATABASE_URL` or `get_config().database_url` via `resolve_database_url`).
    2. **Store-owned retain & document lifecycle**: Implement `begin_retain()` / `RetainSession` (`add(RetainDocumentPart)`, `commit()`, `abort()`), `retain()`, `put_document()`, `put_documents()`, `get_document_record()`, `get_document_records()`, `document_content_hash()`, `delete_document_record()`, `set_document_*()`, and `get_chunk_text()` / `get_chunk_texts()` / `list_chunk_texts()`, writing documents, chunks, entity resolution (`EntityResolver`), facts, and links transactionally into `<prefix>_*` tables using the extension's pool.
    3. **Store-owned mutation & export methods**: Implement `delete_where(bank_id, DeletePredicate)`, `delete_facts()`, `update_memories()`, `apply_edit()` (resolving raw entity names into `<prefix>_entities`), and `scan_memories()` (returning inline `entity_ids` as expected by `export_bank`).
    4. **Mental model & knowledge page search (`index_pages` / `search_pages*`)**: When `store_owned_for == True`, core skips PG page vector/text indexing and delegates page search to `index_pages`, `delete_pages`, `search_pages`, `search_pages_semantic` (and `*_knowledge_pages`). Because `mental_models` and `knowledge_pages` remain in `<tenant_schema>` in PostgreSQL, implement these methods by updating/querying `<tenant_schema>.mental_models` and `<tenant_schema>.knowledge_pages` directly—requiring zero extra page-index tables.
    5. **Control-plane vs. `STORE_TABLES` distinction**: Mixed helpers (`writes.delete_stale_observations`, `engine_curation.purge_bank_rows`) touch both `STORE_TABLES` and control-plane tables (`observation_history`, `attachments`, queues) in one call. `resolve_table` rewrites **only** `table_name in STORE_TABLES` to `"<schema>"."<prefix>_<table>"` and passes all other table names through as `"<schema>"."<table>"`.
- **Phase 2 (Post Upstream [#7072](https://github.com/vectorize-io/hindsight/issues/7072))**:
  - Once upstream exposes an `async table_resolver_for(bank_id, *, conn=conn)` hook on `PostgresMemories` and decouples shared-table assumptions from synchronous `store_owned_for`:
    1. Remove `_pg_sharded` and subclass `PostgresMemories` directly by overriding `table_resolver_for`.
    2. Eliminate the Phase-1 cross-process LRU/TTL routing cache (`TTL = 0` by default) and resolve `(tenant_schema, bank_id)` directly on the active `conn` with per-connection/request deduplication (see [Section 4.3](#43-cross-process-routing-lookup--upstream-7072-transition)).
    3. Remove `RetainSession`, `index_pages` / `search_pages*`, `delete_where`, and self-managed pool plumbing once shared-table checks are decoupled from `store_owned_for`.

## 7. Rolling Schema Upgrades (3-Stage Evolution & Template-Diff Auto-Sync)

Both the extension's own metadata table (`_omh_pg_bank_sharding.bank_storage_routes`) and the dynamic per-bank `<prefix>_*` shard tables evolve through a strict 3-stage pipeline (`Core Alembic → Extension Alembic → Shard Evolution`) enforced identically in `hindsight-api` startup (`run_migrations_and_sync`) and CLI (`pg-bank-sharding-admin migrate` / `hindsight-admin run-db-migration`):

1. **Stage 1 — Core Alembic (`"<tenant_schema>".alembic_version`)**: Upgrades the 8 shared template tables inside each tenant schema to the latest upstream head. `_get_core_alembic_revision()` reads all rows ordered by `version_num` (joined by `,` if multiple branches exist) so revision anchors remain deterministic even if a third-party native extension shares core `alembic_version`.
2. **Stage 2 — Extension Self-Managed Alembic (`_omh_pg_bank_sharding.alembic_version_ext_pg_bank_sharding`)**: Inside `MANIFEST.migration_hook` (`pg_bank_sharding.upgrade:run_migrations_and_sync`, mutually exclusive with `migration_versions`), first invokes `await run_extension_migrations(...)` against the routing DB (either shared with core or isolated via `EXT_PG_BANK_SHARDING_DATABASE_URL`) using the shared `_alembic_env` and `(0x4F4D48, objid)` advisory lock. This ensures any new route-tracking columns (such as `0002_add_shard_schema_version`) exist before Stage 3 runs.
3. **Stage 3 — Per-Bank Shard Evolution (`ShardStep` + Template-Diff)**:
   - Reconciles non-default embedding dimensions on empty core `memory_units` and preserves `mental_models` vector indexes.
   - Opens `data_conn` (core/shard DB) and `route_conn` (routing DB, reused when identical) and processes each provisioned `'sharded'` route in fixed order:
     1. **Ordered `ShardStep`s (`shard_steps.py`)**: Executes any step with `step.version > route.shard_schema_version` strictly in `1..N` order, persisting `shard_schema_version` on `route_conn` immediately after each step for per-bank, per-step resumability. Newly created (or tombstone-revived) banks are stamped with `latest_shard_schema_version()` at route allocation time so they never replay historical steps.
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
   - **Full PostgreSQL `pg_catalog` parity & interleaved upgrade matrix (`test_shard_evolution_and_parity.py`)**: Runs all upstream core migrations on real PG, asserts two-way `pg_catalog` parity (columns, constraints, indexes, vector index, non-internal triggers) across all 8 shard tables, and exercises extension-only (`0001 -> 0002` and extension-only `ShardStep`), core+extension combined leapfrog, born-at-latest new banks, mid-way step failure resumption, tombstone recreation, and separate routing DB topologies.
   - **Extension Alembic hygiene (`scripts/check_extension_hygiene.py --migration-hygiene`)**: Enforces isolated `alembic_version_ext_*`, zero core FKs, acyclic single-head revision graph, and rolling-safe expand-and-contract `upgrade()`.

## 8. Auxiliary Hooks & Operational Guidelines

1. **Required `MemoriesExtension` interface & aggregations**:
   - Implement/delegate the full `MemoriesExtension` contract defined in `hindsight_api/engine/memories/base.py` (including all 29 `@abstractmethod`s).
   - Implement `count_memories_many`, `last_write_at_many`, and `last_document_at_many` for mixed-page `list_banks` rendering.
   - Implement `count_consolidation_backlog` so `engine/maintenance.py` discovers unconsolidated facts across sharded banks.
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
     - `EXT_PG_BANK_SHARDING_MODE`: `none` | `all_new` | `allowlist` (controls routing policy for *newly created* banks only)
     - `EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST`: comma-separated tenant schemas enabled for sharding when mode is `allowlist`
     - `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS`: in-process `(tenant_schema, bank_id)` route cache TTL in seconds (default `30.0` in Phase 1; `<= 0` disables cross-request caching; defaults to `0` in Phase 2 once `#7072` lands)
     - `EXT_PG_BANK_SHARDING_DATABASE_URL` / `EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL`: optional override for routing metadata DB (defaults to Hindsight's PG URL)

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
│   ├── router.py            # RouteStore, Phase 1 LRU/TTL cache -> Phase 2 async conn lookup, legacy detection
│   ├── ddl.py               # LIKE template provisioning, intra-group FKs, vector index, drop
│   ├── upgrade.py           # synced_core_revision check, shard steps, dim align, pg_catalog template-diff sync
│   ├── shard_steps.py       # Linear versioned ShardStep registry & VERIFIED_UPSTREAM_ALEMBIC_HEADS audit baseline
│   ├── cli.py               # Extension maintenance CLI (migrate, rename-bank, reembed, repair-vector-indexes)
│   ├── retain_session.py    # Sharded RetainSession adapter
│   ├── memories.py          # ShardedPostgresMemories(MemoriesExtension) hybrid dispatcher
│   ├── _pg_sharded/         # Phase-1 PG SQL adapter (removed once upstream #7072 lands)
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
1. **Legacy preservation**: Pre-existing bank created before extension activation remains `backend = 'shared'` even under `EXT_PG_BANK_SHARDING_MODE=all_new`, and continues reading/writing shared tables.
2. **Sharded provisioning & concurrency**: Concurrent `ensure_bank_storage` calls for the same new `bank_id` create the 8 `<prefix>_*` tables cleanly with intra-group `ON DELETE CASCADE` FKs, a full-table vector index, zero FK to `banks`, and zero partial indexes added to shared `memory_units`.
3. **End-to-end memory lifecycle on sharded banks**: `begin_retain` / `RetainSession` → 4-arm `recall_unified` (semantic, BM25, graph, temporal) → `count_consolidation_backlog` & consolidation → `index_pages` / `search_pages_semantic` (`mental_models` / `reflect`) → `apply_edit` & `delete_where` → `delete_document` (cascades chunks/units) → single-unit delete (cascades `unit_entities`/`memory_links`) → `bank_transfer` (`scan_memories` with `entity_ids`) → `delete_bank` (`drop_bank_storage` drops all 8 tables and route row).
4. **Non-default embedding dimensions**: Run provisioning and `migration_hook` with a non-default dimension (e.g. `FakeEmbeddings(dimension=768)`) with `store_owned = False` and per-bank `store_owned_for(bank_id)` to verify empty template `memory_units` and `<prefix>_memory_units` align to `vector(768)` and `mental_models` retains its vector index.
5. **Mixed-tenant, multi-tenant, dual-process & ASGI lifecycle resilience**: Mixed `list_banks` (`shared` + `sharded` in one tenant) reports accurate `fact_count` / `last_write_at` / `last_document_at`; identical `bank_id` values in two tenant schemas resolve to independent routes and tables; dual independent `ShardedPostgresMemories` / `Router` instances verify cross-process cache refresh, `UndefinedTableError` fallback before API migrations, lazy pool init under `pg0://` (`initialize()` concurrent with `start_pg0()`), and ASGI HTTP lifecycle execution (`OmhLifecycleBridgeHttpExtension` / `migration_hook`).
6. **Rolling schema upgrade**: Alter a core template table (e.g., add column + index + bump `alembic_version`), run template-diff sync, verify `<prefix>_*` receives the new column/index and subsequent runs short-circuit via `synced_core_revision`.
7. **Repository CI gates pass**:
   - `uv run pytest` in `extensions/pg-bank-sharding`
   - `python3 scripts/check-extension-manifests.py`
   - `python3 scripts/check_extension_hygiene.py`
   - `bash ci/audit-non-invasive.sh --cleanliness-only`

## 11. Estimated Scope & Upstream Impact

### Phase 1 (Without Modifying `upstream/hindsight/`)
- **Vendored SQL adapter (`_pg_sharded/`)**: ~13,049 lines copied from upstream (`postgres.py` + `pg/*.py`), with ~200–300 lines of targeted edits to thread `resolve_table` through `postgres.py`, the 4 holdout `pg/` modules, and the 2 `DataAccessOps` methods (`insert_facts_batch`, `bulk_insert_links`).
- **Original extension code (~1,400–2,000 lines)**:
  - `manifest.py` + `migrations/` + `router.py`: ~250–350 lines
  - `ddl.py` + `upgrade.py`: ~350–500 lines
  - `memories.py` (`store_owned` contract: lazy pool, `RetainSession`, document CRUD, `delete_where`, `apply_edit`, `scan_memories`, `index_pages` / `search_pages*`, aggregations, `count_consolidation_backlog`): ~800–1,200 lines
- **Test suite (~800–1,200 lines)**: Unit tests + `pg0-embedded` end-to-end behavioral integration tests.

### Reduction After Upstream [#7072](https://github.com/vectorize-io/hindsight/issues/7072)
- **Async table-resolver injection (`async table_resolver_for(..., *, conn=None)`)**: Eliminates the entire **~13,049-line `_pg_sharded/` copy** and its baseline-sync maintenance burden, while allowing route lookups to reuse the active `conn` instead of relying on cross-process TTL caches. (`memories.py` keeps the `store_owned` adapter layer of ~800–1,200 lines only if `store_owned_for` remains `True`.)
- **Table-resolver injection + decoupling "shared-table checks" from "non-SQL `store_owned`"**: Also removes `RetainSession`, `index_pages` / `search_pages*`, `delete_where`, self-managed pool plumbing, and cross-process route caching—shrinking new extension code to **~500–800 lines** (`router.py` + `ddl.py` + `upgrade.py` + `table_resolver_for`) and tests to **~400–600 lines**.

