# `pg-bank-sharding`

[简体中文](README.zh-CN.md)

Per-bank PostgreSQL table sharding extension for **oh-my-hindsight**. It keeps all tables inside the tenant's existing PostgreSQL schema, starts banks on shared core tables in default `auto` mode and promotes growing banks online to dedicated per-bank `STORE_TABLES` via `MemoriesExtension`. Explicit static modes remain available.

> **Status**: Implemented (`PostgresMemories` per-bank PostgreSQL shard router + `_seams.py` + CLI + Docker wrapper).

## Usage

Activate the extension through `omh-bootstrap`:

```sh
OMH_ENABLED_EXTENSIONS=pg_bank_sharding
EXT_PG_BANK_SHARDING_MODE=auto      # auto | none | all_new | allowlist
```

Key environment variables:
- `EXT_PG_BANK_SHARDING_MODE`: `auto` (default), `none`, `all_new`, or `allowlist`
- `EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST`: comma-separated schemas for `allowlist` mode
- `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS`: optional in-process route cache TTL in seconds (default `0.0` — direct async lookup on active connection; set `> 0` only for high-RTT cross-region links)
- `EXT_PG_BANK_SHARDING_DATABASE_URL`: optional separate PostgreSQL URL for `_omh_pg_bank_sharding.bank_storage_routes`

Maintenance CLI (also bridged automatically by `docker/omh-bin/hindsight-admin` when `pg_bank_sharding` is enabled):
- `pg-bank-sharding-admin migrate` — runs core + extension migrations and template-diff shard sync
- `pg-bank-sharding-admin rename-bank --from <old> --to <new>` — renames shared or sharded banks + route metadata
- `pg-bank-sharding-admin reembed --schema <schema>` — online `embedding_next` re-embed across core tables and `<prefix>_memory_units` shards
- `pg-bank-sharding-admin repair-vector-indexes [--schema <schema>]` — builds missing or newly eligible shard vector indexes (`CONCURRENTLY`)

## Documentation

- [Deployment & Operations Guide (English)](DEPLOYMENT.md) | [部署与运维指南 (简体中文)](DEPLOYMENT.zh-CN.md)
- [User & Integration Guide (English)](USAGE.md) | [用户与接入使用指南 (简体中文)](USAGE.zh-CN.md)
- [Design Document (English)](DESIGN.md) | [设计文档 (简体中文)](DESIGN.zh-CN.md)

## Online promotion and recovery

Default `auto` keeps small banks shared. Active `memory_units` below 10k use exact B-tree filtering/top-N distance sorting when the native vector minimum is set; 10k–500k can use native partial HNSW; at 500k the extension promotes to dedicated full-table HNSW. Set `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS=10000` for those native tiers. These counts exclude archived facts and child edges.

| Setting | Default | Behavior |
| --- | --- | --- |
| `EXT_PG_BANK_SHARDING_MODE` | `auto` | Growing shared banks promote; explicit `none`, `allowlist`, `all_new` remain supported |
| `EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS` | `500000` | Two capped active-row samples at least 60 seconds apart; `0` disables threshold admission |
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

See the [deployment contract](DEPLOYMENT.md) and [coordination/CDC design](DESIGN.md).
