# `pg-bank-sharding` Deployment & Operations Guide

[简体中文](DEPLOYMENT.zh-CN.md) | [Design Document](DESIGN.md) | [Usage Guide](USAGE.md)

Operational runbook for deploying, configuring, administering, upgrading, and safely decommissioning `pg-bank-sharding` in **oh-my-hindsight**.

## 1. Deployment Prerequisites & Architecture Impact

- **Database**: PostgreSQL with `pgvector` (or another Hindsight-supported PostgreSQL vector extension such as `vchord`, `pgvectorscale`, or `scann` / AlloyDB ScaNN) and text-search extensions configured identically to upstream Hindsight. Oracle is **not** supported.
- **No modifications to `upstream/hindsight/`**: `pg-bank-sharding` loads as a `MemoriesExtension` (`id = "pg_bank_sharding"`) via `omh-bootstrap`.
- **Single vs. Split Tables Inside a Tenant Schema**:
  - The 8 high-volume `STORE_TABLES` (`documents`, `chunks`, `memory_units`, `invalidated_memory_units`, `entities`, `unit_entities`, `entity_cooccurrences`, `memory_links`) are cloned per newly sharded bank as `<table_prefix>_*` (`bank_<8_hex>_*`).
  - The remaining 21 core tables (`banks`, `bank_aliases`, `bank_stats_cache`, `directives`, `webhooks`, `mental_models`, `mental_model_history`, `knowledge_pages`, `observation_history`, `attachments`, `async_operations`, `graph_maintenance_queue`, `entity_maintenance_queue`, `audit_log`, `llm_requests`, `kb_*`, `file_storage`) stay unified in each tenant schema.
  - Route metadata lives in `_omh_pg_bank_sharding.bank_storage_routes` (migration history tracked in `_omh_pg_bank_sharding.alembic_version_ext_pg_bank_sharding`).
- **Reserved Schema Prefix for Custom `TenantExtension`**: If you deploy a custom multi-tenant `TenantExtension`, treat `_omh_*` (including `_omh_pg_bank_sharding`) as a reserved internal schema prefix alongside `public` and `pg_*` so `list_tenants()` / schema walks do not attempt to run core Hindsight migrations inside `_omh_pg_bank_sharding`.

## 2. Configuration & Environment Variables

Activate the extension via `omh-bootstrap` (`HINDSIGHT_API_MEMORIES_EXTENSION` is expanded automatically and is mutually exclusive with any other `memories` extension):

```bash
OMH_ENABLED_EXTENSIONS=pg_bank_sharding
# Or coexist with other non-exclusive extensions (e.g. voice_memory):
# OMH_ENABLED_EXTENSIONS=pg_bank_sharding,voice_memory
```

> Do **not** manually set `HINDSIGHT_API_MEMORIES_EXTENSION` alongside `OMH_ENABLED_EXTENSIONS` (neither in process env nor `.env`); `omh-bootstrap` fails fast on conflicting manual overrides.

### Extension Variables

| Variable | Default | Meaning |
| --- | --- | --- |
| `EXT_PG_BANK_SHARDING_MODE` | `auto` | `auto` starts banks shared and promotes after consecutive threshold samples. Explicit `all_new`, `none`, and `allowlist` retain their new-bank routing behavior; durable routes remain authoritative. |
| `EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST` | `""` | Comma-separated PostgreSQL tenant schema names enabled for sharding when `EXT_PG_BANK_SHARDING_MODE=allowlist` (for example, `tenant_acme,tenant_beta`). |
| `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS` | `0.0` | Optional in-process `(tenant_schema, bank_id)` route cache TTL in seconds (`0.0` disables cross-request caching and queries the active async connection directly with per-checkout deduplication; set `> 0` only on high-RTT WAN links). |
| `EXT_PG_BANK_SHARDING_DATABASE_URL` | Unset (uses primary PG) | Optional PostgreSQL URL for `_omh_pg_bank_sharding.bank_storage_routes`. |
| `EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL` | Unset | Optional high-privilege/direct PostgreSQL URL used when running `_omh_pg_bank_sharding` Alembic migrations (`EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL` → `EXT_PG_BANK_SHARDING_DATABASE_URL` → `HINDSIGHT_API_MIGRATION_DATABASE_URL` → `HINDSIGHT_API_DATABASE_URL`). |

### Recommended Companion Hindsight Settings

- **`HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS`**: Keep a positive threshold (e.g., `1000`–`10000`) so small legacy (`shared`) banks remaining on shared `memory_units` do not accumulate unnecessary empty partial vector indexes.
- **Object storage (`HINDSIGHT_API_FILE_STORAGE_TYPE`)**: When handling large file attachments alongside many sharded banks, configure S3/GCS/Azure `FileStorage` so `file_storage` BYTEA rows do not bloat the primary database.
- **Skipping startup migrations (`OMH_SKIP_MIGRATIONS=true`)**: Skips extension migrations and shard template-diff sync (`run_manifest_migrations`) on replica startup when you run them in a pre-deploy job (`hindsight-admin run-db-migration`); pair with `HINDSIGHT_API_RUN_MIGRATIONS_ON_STARTUP=false` if also skipping core Alembic checks on API startup.

## 3. Process Topology & Startup Ordering

1. **Docker Entrypoints (`/app/omh-bin/*`)**:
   - `hindsight-api`, `hindsight-worker`, and `hindsight-admin` wrappers automatically run through `omh-bootstrap`, resolving `OMH_ENABLED_EXTENSIONS=pg_bank_sharding`.
   - Outside Docker, prefix commands with `omh-bootstrap` (for example, `omh-bootstrap hindsight-api` or `omh-bootstrap omh-worker`).
2. **Startup Migration Ordering**:
   - `OmhLifecycleBridgeHttpExtension` runs `pg_bank_sharding.upgrade:run_migrations_and_sync` during `hindsight-api` startup (creating `_omh_pg_bank_sharding.bank_storage_routes`, reconciling embedding dimensions on empty core templates / `mental_models` indexes, and template-diff syncing existing `<prefix>_*` shard tables).
   - Standalone `hindsight-worker` does **not** load `HttpExtension`. In production, run a pre-deploy migration (`hindsight-admin run-db-migration`) or ensure `hindsight-api` initializes before workers process traffic. (If a worker briefly starts before `_omh_pg_bank_sharding.bank_storage_routes` exists, `RouteStore` probes `to_regclass` safely without aborting open transactions and treats banks as `shared` until the table is created.)
3. **Multi-Replica Routing Consistency**:
   - With the default `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS=0.0`, route lookups execute directly on the active PostgreSQL connection (memoized per checkout), so there is **no cross-replica route staleness window** and deleted `'shared'` or `'sharded'` `bank_id`s can be reused immediately according to the active sharding policy.
   - If you explicitly opt into `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS > 0` for high-RTT links: committed `'shared'` routes remain pinned across deletion/recreation to prevent cross-replica split-brain, and after deleting a `'sharded'` bank you should wait past the TTL window before recreating the same `bank_id`.

## 4. Database Upgrades, Backups & Admin CLI Operations

Always invoke admin commands with `OMH_ENABLED_EXTENSIONS=pg_bank_sharding` through `/app/omh-bin/hindsight-admin` (or `omh-bootstrap hindsight-admin` / `pg-bank-sharding-admin`). Running upstream `hindsight-admin` unbootstrapped silently falls back to unsharded `PostgresMemories`.

| Task | Supported Command | Notes |
| --- | --- | --- |
| **Schema migration + shard template sync** | `hindsight-admin run-db-migration` *(or `pg-bank-sharding-admin migrate [--schema <schema>] [--embedding-dimension <dim>] [--skip-extension-reconcile]`)* | Runs core Alembic migrations, upgrades `_omh_pg_bank_sharding`, aligns empty `memory_units` vector dimension & `mental_models` indexes, and applies additive columns/constraints/indexes (`pg_catalog` template diff) to every `<prefix>_*` shard. |
| **Rename a shared or sharded bank** | `hindsight-admin rename-bank --from <old> --to <new> [--schema <schema>] [--dry-run]` | Updates core tables, `<prefix>_*` shard tables, and `_omh_pg_bank_sharding.bank_storage_routes` atomically. Always supports `--dry-run`. |
| **Online embedding model change (`reembed`)** | `hindsight-admin reembed --schema <schema> \| --all-schemas [--finish] [--batch-size 256] [--concurrency 4] [--sleep 0.0]` | Re-embeds core `memory_units` / `mental_models` **plus every `<prefix>_memory_units` shard** before swapping `embedding_next` -> `embedding`. Pass `--finish` only after all API/worker replicas use the new model. |
| **Build deferred shard vector indexes** | `pg-bank-sharding-admin repair-vector-indexes [--schema <schema>]` | Builds missing or newly eligible shard vector indexes (`CONCURRENTLY`, e.g., when a shard grows past a deferred threshold such as AlloyDB ScaNN `>= 10k` rows). |
| **Per-bank portable export / import** | `hindsight-admin export-bank ...` / `import-bank ...` | Safe as long as invoked through `/app/omh-bin/hindsight-admin` or `omh-bootstrap`. |
| **Full database backup / restore** | **PostgreSQL-native `pg_dump` / physical snapshots / PITR** | Upstream `hindsight-admin backup` and `restore` are **intentionally blocked** on schemas containing sharded banks because upstream only reads static `BACKUP_TABLES` and omits `<prefix>_*` shards and route metadata. |

### Baseline Upgrade Checklist

When bumping `upstream/hindsight` to a newer release:
1. Review any new upstream `alembic/versions/` touching the 8 `STORE_TABLES` for destructive renames or data backfills (purely additive columns/defaults/indexes are handled automatically by `pg-bank-sharding-admin migrate`).
2. Run pre-deploy `OMH_ENABLED_EXTENSIONS=pg_bank_sharding hindsight-admin run-db-migration` (with `OMH_SKIP_MIGRATIONS=true` on rolling replicas if separating DDL from rollout).

## 5. Safely Disabling or Uninstalling

Unlike read-side/parser extensions, **`pg-bank-sharding` owns the storage location of sharded banks**.

1. If any banks already have `backend = 'sharded'` (`SELECT tenant_schema, bank_id, table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes WHERE backend = 'sharded'`), simply removing `pg_bank_sharding` from `OMH_ENABLED_EXTENSIONS` makes native `PostgresMemories` read and write the shared tables for those `bank_id`s—making their existing sharded memories invisible and causing **split-brain** if `pg_bank_sharding` is later re-enabled.
2. **To pause sharding temporarily and resume later**: keep `pg_bank_sharding` in `OMH_ENABLED_EXTENSIONS` and set `EXT_PG_BANK_SHARDING_MODE=none` (existing sharded banks continue routing cleanly without split-brain while new banks use shared tables; switch back to `all_new` or `allowlist` whenever you want to resume).
3. To decommission permanently without data loss:
   - While `pg_bank_sharding` is still enabled, export every `sharded` bank (`hindsight-admin export-bank --bank <bank_id> --output <path>`), **delete** those sharded banks so their `<prefix>_*` tables are dropped cleanly, or consolidate them externally;
   - Remove `pg_bank_sharding` from `OMH_ENABLED_EXTENSIONS`;
   - Re-import the exported archives into shared storage (`hindsight-admin import-bank ...`);
   - Optionally drop `_omh_pg_bank_sharding` once confirmed no sharded tables remain (`DROP SCHEMA _omh_pg_bank_sharding CASCADE;`).

## Online promotion and recovery

Default `auto` keeps small banks shared. Active `memory_units` below 10k use exact B-tree filtering/top-N distance sorting when the native vector minimum is set; 10k–500k can use native partial HNSW; at 500k the extension promotes to dedicated full-table HNSW. Set `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS=10000` for those native tiers. These counts exclude archived facts and child edges.

| Setting | Default | Behavior |
| --- | --- | --- |
| `EXT_PG_BANK_SHARDING_MODE` | `auto` | Growing shared banks promote; explicit `none`, `allowlist`, `all_new` remain supported |
| `EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS` | `500000` | Two capped active-row samples at least 10 minutes apart; `0` disables threshold admission |
| `EXT_PG_BANK_SHARDING_MAX_CONCURRENT_MIGRATIONS` | `1` | Cluster session advisory slots held for all expensive manual/automatic/recovery work |
| `EXT_PG_BANK_SHARDING_MAX_SHARDED_BANKS` | `2000` | Automatic circuit cap counts published shards plus staging reservations; manual promotion warns and may exceed it |
| `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS` | `0` | Online promotion rejects nonzero TTL before creating artifacts |

```sh
pg-bank-sharding-admin promote-bank customer-a --schema public --dry-run
pg-bank-sharding-admin promote-bank customer-a --schema public
pg-bank-sharding-admin sharding-status --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_shared --schema public
pg-bank-sharding-admin set-bank-policy customer-a auto --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_sharded --schema public
```

Dry-run reports all eight row counts and shared-relation size estimates without creating a job or shadow table. `pinned_shared` prevents promotion; change policy explicitly before manual promotion. `pinned_sharded` is durable promotion intent even with threshold 0 or mode `none`. Setting `pinned_shared` on a published shard rejects: promotion is one-way. There is no online demotion; retirement drops the shard, and portable export/delete/import is the offline fallback.

The durable states are `preparing → backfilling → catching_up → cutting_over → cleaning_up → idle`; `failed` exposes error/backoff and any incomplete teardown. The worker runs through the store's initialize/shutdown lifecycle in both APIs and standalone workers, waits for resolved PostgreSQL/migrated metadata, and recovers interrupted jobs in every mode. Failed pre-publication work is aborted from shared authority and backed off (initially 900 seconds). After publication, recovery only resumes forward cleanup. Status exposes policy, pending intent, phase, errors, backoff and reserved capacity. Temporary CLI stores do not start a threshold scan. Keep cap settings identical across replicas.

### Coordination and deployment contract

Upgrade and restart **every API and worker node** with protection-aware code before admitting promotion; TTL 0 cannot fence an old binary. Data, routing and migration URLs must resolve to the same ordinary PostgreSQL endpoint/database. Equivalent ordinary DSNs are accepted conservatively; separate routing DBs remain supported for static routing but cannot promote. Direct/session-affine PostgreSQL connections are required for advisory session leases. Transaction-only pooling and ambiguous proxy/alias discovery are outside this deployment contract.

A logical operation holds a shared bank lease before route selection through all its connections, transactions, joined parallel branches and final buffer flush. Direct transactional store calls also take a native shared transaction advisory lock that lasts through the real outer commit/rollback. A fresh operation reads the committed route after acquiring protection, bypassing stale checkout memo and process cache. Streams retain a lease until exhaustion/close/cancellation and scope ContextVars only during iteration steps. Direct entity buffers retain their lease until flush/discard. Already-open repeatable-read/serializable snapshots are rejected for routed access; use native READ COMMITTED and retry at a fresh boundary.

Delete and rename acquire ownership before sorted exclusive bank fences and core row locks. Full deletion cleans migration artifacts before recreation; rename requires neither key to be migrating. Ordinary shard maintenance coordinates through the same ownership namespace. Long requests/readers defer cutover instead of being killed; exclusive acquisition and publication have separate five-second budgets and affect only that bank.

### PostgreSQL tuning for online promotion

After copying a large bank (e.g., `>= 500,000` `memory_units`), online promotion builds the shard's full-table vector index under a `15min` `statement_timeout`. Unlike B-tree builds, `pgvector` HNSW constructs an in-memory random graph bounded by PostgreSQL's `maintenance_work_mem` (default `64MB`). If the graph exceeds `maintenance_work_mem`, index creation spills to random disk I/O and degrades by an order of magnitude.

Recommended PostgreSQL server settings for production instances running online promotion:

| PostgreSQL Setting | Default | Recommended | Why |
| --- | --- | --- | --- |
| `maintenance_work_mem` | `64MB` | `1GB`–`4GB` (sized to instance RAM) | Keeps 500k+ HNSW graph builds in memory and avoids 15-minute build timeouts |
| `autovacuum_work_mem` | `-1` (inherits `maintenance_work_mem`) | `64MB`–`256MB` (explicit) | Prevents `autovacuum_max_workers` from each inheriting a multi-GB `maintenance_work_mem` |
| Container `/dev/shm` (`--shm-size`) | `64MB` (Docker default) | `>= 2g`–`4g` (Docker / K8s) | Required for parallel `CREATE INDEX` (`max_parallel_maintenance_workers`); `64MB` causes `No space left on device` |
| `max_parallel_maintenance_workers` | `2` | `2`–`4` (1/4–1/2 of vCPU, `<= max_parallel_workers`) | Speeds up CPU-bound parallel HNSW and B-tree index builds while leaving CPU headroom for live traffic |
| `max_wal_size` | `1GB` | `4GB`–`16GB` | Reduces forced checkpoints and full-page-write WAL amplification during large copy, index build, and cleanup phases |
| `work_mem` | `4MB` | `16MB`–`64MB` | Keeps 5,000-row batch `EXCEPT` / hash-join / sort operations in memory without excessive per-connection memory risk |
| `shared_buffers` | `128MB` | ~25% of instance RAM | Caches hot pages while leaving remaining RAM for OS page cache and per-backend memory |

Verify the key active settings before promoting large banks:

```sql
SHOW maintenance_work_mem;
SHOW autovacuum_work_mem;
SHOW max_parallel_maintenance_workers;
SHOW max_wal_size;
SHOW work_mem;
SHOW shared_buffers;
```

`Promotion.preflight()` logs a warning (without blocking or modifying session memory) when `maintenance_work_mem <= 64MB`.

The pending-key CDC, atomic cutover and resumable cleanup protocol is detailed in the [design document](DESIGN.md#online-promotion-and-recovery).
