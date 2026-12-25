# `pg-bank-sharding`

[简体中文](README.zh-CN.md)

Per-bank PostgreSQL table sharding extension for **oh-my-hindsight**. It keeps all tables inside the tenant's existing PostgreSQL schema; by default (`EXT_PG_BANK_SHARDING_MODE=none`) automatic rollover and online promotion are disabled while durable routes and the tenant's current active shared pool remain authoritative (native `pool 0` by default, or an active `pool_NNNN` opened via `auto` or manual `seal-pool`). Enabling `auto` mode scales automatically across three tiers — native shared (`pool 0`), forward-only rollover pools (`pool_0001..N` capped at `pool_max_banks` live banks each), and online-promoted dedicated per-bank `STORE_TABLES` (`bank_<hex>_*`) via `MemoriesExtension`.

> **Status**: Implemented (`PostgresMemories` per-bank PostgreSQL shard router + `_seams.py` + CLI + Docker wrapper).

## Usage

Activate the extension through `omh-bootstrap`:

```sh
OMH_ENABLED_EXTENSIONS=pg_bank_sharding
EXT_PG_BANK_SHARDING_MODE=none      # none | auto
```

Key environment variables:
- `EXT_PG_BANK_SHARDING_MODE`: `none` (default) or `auto`
- `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS`: max live banks per shared pool in `auto` mode before zero-copy rollover to `pool_NNNN_*` (default `200`; `0` disables pooled rollover)

Maintenance CLI (also bridged automatically by `docker/omh-bin/hindsight-admin` when `pg_bank_sharding` is enabled):
- `pg-bank-sharding-admin migrate` — runs core + extension migrations and template-diff shard & pool sync
- `pg-bank-sharding-admin rename-bank --from <old> --to <new>` — renames shared, pooled, or sharded banks + route metadata
- `pg-bank-sharding-admin reembed --schema <schema>` — online `embedding_next` re-embed across core tables, rollover `pool_*_memory_units`, and dedicated `bank_*_memory_units`
- `pg-bank-sharding-admin repair-vector-indexes [--schema <schema>]` — builds missing or newly eligible shard vector indexes (`CONCURRENTLY`)
- `pg-bank-sharding-admin seal-pool --schema <schema>` — proactively seals the active shared pool and opens the next `pool_NNNN` bucket

## Documentation

- [Deployment & Operations Guide (English)](DEPLOYMENT.md) | [部署与运维指南 (简体中文)](DEPLOYMENT.zh-CN.md)
- [User & Integration Guide (English)](USAGE.md) | [用户与接入使用指南 (简体中文)](USAGE.zh-CN.md)
- [Design Document (English)](DESIGN.md) | [设计文档 (简体中文)](DESIGN.zh-CN.md)

## Online promotion and recovery

When `EXT_PG_BANK_SHARDING_MODE=auto` is enabled, it combines two orthogonal caps: **width** (`EXT_PG_BANK_SHARDING_POOL_MAX_BANKS`, default `200`, sealing and rolling over to empty `pool_NNNN_*` tables with zero copy) and **depth** (`EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS`, default `500000`, promoting elephant banks online from `pool 0` or `pool_NNNN` into dedicated `bank_<hex>_*` shards). Active `memory_units` below 10k use exact B-tree filtering/top-N distance sorting when `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS=10000` is set; 10k–500k use per-bank partial HNSW on their pool table; at 500k the extension promotes to dedicated full-table HNSW.

| Setting | Default | Behavior |
| --- | --- | --- |
| `EXT_PG_BANK_SHARDING_MODE` | `none` | Default `none` disables automatic rollover and online promotion while honoring existing routes and the current active shared pool (native `pool 0` by default, or an active `pool_NNNN` opened via `auto` or `seal-pool`); set `auto` for automatic three-tier pooled rollover + online promotion |
| `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS` | `200` | Max live memory banks per active shared pool before sealing and opening `pool_NNNN`; `0` disables rollover |
| `EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS` | `500000` | Two capped active-row samples at least 10 minutes apart (in `pool 0` or `pool_NNNN`); `0` disables threshold admission |
| `EXT_PG_BANK_SHARDING_MAX_CONCURRENT_MIGRATIONS` | `1` | Cluster session advisory slots held for all expensive manual/automatic/recovery work |
| `EXT_PG_BANK_SHARDING_MAX_TABLE_GROUPS` | `2000` | Unified table-group capacity cap (1 group = 8 `STORE_TABLES`) across dedicated shards + reserved promotions + active/sealed rollover pools; manual promotion/`seal-pool` warns and may exceed it, rollover falls back to current active pool |

```sh
pg-bank-sharding-admin promote-bank customer-a --schema public --dry-run
pg-bank-sharding-admin promote-bank customer-a --schema public
pg-bank-sharding-admin sharding-status --schema public
pg-bank-sharding-admin seal-pool --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_shared --schema public
pg-bank-sharding-admin set-bank-policy customer-a inherit --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_sharded --schema public
```

Dry-run reports all eight row counts and shared-relation size estimates without creating a job or shadow table. `inherit` (default) follows global `EXT_PG_BANK_SHARDING_MODE` without per-bank pinning; `pinned_shared` prevents promotion (change policy explicitly before manual promotion); `pinned_sharded` is durable promotion intent even with threshold 0 or mode `none`. Setting `pinned_shared` on a published shard rejects: promotion is one-way. There is no online demotion; retirement drops the shard, and portable export/delete/import is the offline fallback.

The durable states are `preparing → backfilling → catching_up → cutting_over → cleaning_up → idle`; `failed` exposes error/backoff and any incomplete teardown. The worker runs through the store's initialize/shutdown lifecycle in both APIs and standalone workers, waits for resolved PostgreSQL/migrated metadata, and recovers interrupted jobs in every mode. Failed pre-publication work is aborted from shared authority and backed off (initially 900 seconds). After publication, recovery only resumes forward cleanup. Status exposes policy, pending intent, phase, errors, backoff and reserved capacity. Temporary CLI stores do not start a threshold scan. Keep cap settings identical across replicas.

### Coordination and deployment contract

Upgrade and restart **every API and worker node** with `pooled`-aware, protection-aware code (keeping `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS=0` during rolling upgrade) before enabling pooled rollover or admitting promotion; direct route lookups alone cannot fence an old binary or route `'pooled'` rows safely. Data and migration URLs must resolve to the same ordinary PostgreSQL endpoint/database (routing metadata lives in `_omh_pg_bank_sharding` inside the same database). Direct/session-affine PostgreSQL connections are required for advisory session leases. Transaction-only pooling and ambiguous proxy/alias discovery are outside this deployment contract.

See the [deployment contract](DEPLOYMENT.md) and [coordination/CDC design](DESIGN.md).
