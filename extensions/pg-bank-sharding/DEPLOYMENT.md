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
| `EXT_PG_BANK_SHARDING_MODE` | `all_new` | Routing policy for **newly created** banks only: `all_new` (shard every new bank), `none` (keep all new banks on shared tables), or `allowlist` (shard only new banks in allowlisted tenant schemas). Changing this flag **never** moves existing banks. |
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
