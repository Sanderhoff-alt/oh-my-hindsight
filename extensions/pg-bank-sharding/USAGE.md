# `pg-bank-sharding` User & Integration Guide

[简体中文](USAGE.zh-CN.md) | [Deployment Guide](DEPLOYMENT.md) | [Design Document](DESIGN.md)

Guide for application developers, SDK consumers, and Control Plane Web UI users interacting with a Hindsight deployment that has `pg-bank-sharding` enabled.

## 1. Key Takeaways

- **100% API, SDK, and Web UI Transparent**: `pg-bank-sharding` runs entirely behind Hindsight's `MemoriesExtension` seam (`has_ui = False`). It adds **zero new HTTP routes**, requires **zero SDK or payload changes**, and requires **zero Control Plane UI changes**.
- **Existing Banks Start Shared**: Banks created before activation start on shared core tables; manual promotion or consecutive automatic threshold samples can move them online.
- **New Banks Scale Isolatedly**: Under the explicit `all_new` policy (or `allowlist` for opted-in tenant schemas), newly created banks automatically receive dedicated `<prefix>_*` PostgreSQL tables and full-table vector indexes inside the tenant schema.

## 2. Backend HTTP API & SDK Behavior

All existing `/v1/default/banks/{bank_id}/*` endpoints (`PUT`, `DELETE`, `retain`, `recall`, `reflect`, `documents`, `mental-models`, `operations`, `webhooks`, `export`/`import`, MCP tools) behave identically from the caller's perspective:

- **Mixed-storage Bank Listing (`GET /v1/default/banks`)**: Native shared (`pool 0`), rollover pooled (`pool_NNNN`), and dedicated sharded (`bank_<hex>`) banks inside the same tenant appear seamlessly in the same list with accurate `memory_count` / timestamps.
- **Bank Deletion Cleanup**: Deleting a `sharded` bank drops its 8 dedicated tables immediately (`DROP TABLE ... CASCADE`). Deleting a `pooled` bank removes only that bank's rows and partial vector indexes without touching sibling banks, and automatically drops the sealed pool once its last live/cleaning bank is gone (native `pool 0` is never dropped).
- **Bank Aliasing (`bank_aliases`) & Linked Knowledge Banks (`reflect`)**: Continue working unchanged because `banks`, `bank_aliases`, `mental_models`, and `kb_*` remain unified in the tenant schema.
- **Metrics Dimension**: Prometheus metrics emitted by Hindsight's `memories_backend_for(bank_id)` helper carry `memories_backend="pg_bank_sharding:sharded"` on dedicated sharded banks, `memories_backend="pg_bank_sharding:pooled"` on rollover pooled banks, and `memories_backend="postgres"` on native shared banks.

### Operational Caveats Visible to API Callers

1. **Deleting & Recreating the Same `bank_id`**:
   - Route state is read directly on the active PostgreSQL connection with zero cross-replica staleness, so deleting any bank (`shared` or `sharded`) and recreating the same `bank_id` immediately follows the current sharding policy cleanly.
2. **Renaming a Bank (`rename-bank`)**:
   - Do **not** rename banks via raw SQL edits to core tables. Use the sharding-aware admin CLI (`hindsight-admin rename-bank --from <old> --to <new>`) so `<prefix>_*` rows and `_omh_pg_bank_sharding.bank_storage_routes` update together.

## 3. Control Plane Web UI Behavior

- No extra Web UI tabs, toggles, or setup steps are exposed (`has_ui = False`).
- All native Control Plane views (**Bank Selector**, **Documents**, **Memories**, **Recall**, **Reflect**, **Operations**, **Stats**) work out of the box across both `shared` and `sharded` banks.
- Per-bank portable transfer (`export-bank` / `import-bank`) via Admin CLI continues to work normally whenever invoked through `/app/omh-bin/hindsight-admin` or `omh-bootstrap` (note that `hindsight-admin backup` / `restore` is blocked on sharded schemas in favor of `pg_dump` / physical snapshots; see [DEPLOYMENT.md](DEPLOYMENT.md#4-database-upgrades-backups--admin-cli-operations)).

## Online promotion and recovery

Default `auto` scales high bank-count tenants across three tiers using two orthogonal caps: **width** (`EXT_PG_BANK_SHARDING_POOL_MAX_BANKS`, default `200`, sealing the active shared pool and rolling over to empty `pool_NNNN_*` tables with zero data copy) and **depth** (`EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS`, default `500000`, promoting elephant banks online from `pool 0` or `pool_NNNN` to dedicated `bank_<hex>_*` shards). Active `memory_units` below 10k use exact B-tree filtering/top-N distance sorting when `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS=10000` is set; 10k–500k use per-bank partial HNSW on their pool table (`memory_units` or `pool_NNNN_memory_units`); at 500k the extension promotes to dedicated full-table HNSW.

| Setting | Default | Behavior |
| --- | --- | --- |
| `EXT_PG_BANK_SHARDING_MODE` | `auto` | Three-tier pooled rollover + online promotion; explicit `none`, `allowlist`, `all_new` remain supported |
| `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS` | `200` | Max live memory banks per active shared pool before sealing and opening `pool_NNNN`; `0` disables rollover |
| `EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS` | `500000` | Two capped active-row samples at least 10 minutes apart (in `pool 0` or `pool_NNNN`); `0` disables threshold admission |
| `EXT_PG_BANK_SHARDING_MAX_CONCURRENT_MIGRATIONS` | `1` | Cluster session advisory slots held for all expensive manual/automatic/recovery work |
| `EXT_PG_BANK_SHARDING_MAX_SHARDED_BANKS` | `2000` | Unified capacity cap across dedicated shards + reserved promotions + active/sealed rollover pools; manual promotion/`seal-pool` warns and may exceed it, rollover falls back to current active pool |

```sh
pg-bank-sharding-admin promote-bank customer-a --schema public --dry-run
pg-bank-sharding-admin promote-bank customer-a --schema public
pg-bank-sharding-admin sharding-status --schema public
pg-bank-sharding-admin seal-pool --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_shared --schema public
pg-bank-sharding-admin set-bank-policy customer-a auto --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_sharded --schema public
```

Dry-run reports all eight row counts and source-pool relation size estimates without creating a job or shadow table. `pinned_shared` keeps a `shared` or `pooled` bank in its current pool without auto-promotion; change policy explicitly before manual promotion. `pinned_sharded` is durable promotion intent even with threshold 0 or mode `none`. Setting `pinned_shared` on a published dedicated shard rejects: promotion is one-way. There is no online demotion; retirement drops the shard, and portable export/delete/import is the offline fallback.

The durable states are `preparing → backfilling → catching_up → cutting_over → cleaning_up → idle`; `failed` exposes error/backoff and any incomplete teardown. The worker runs through the store's initialize/shutdown lifecycle in both APIs and standalone workers, waits for resolved PostgreSQL/migrated metadata, and recovers interrupted jobs in every mode. Failed pre-publication work is aborted from shared authority and backed off (initially 900 seconds). After publication, recovery only resumes forward cleanup. Status exposes policy, pending intent, phase, errors, backoff and reserved capacity. Temporary CLI stores do not start a threshold scan. Keep cap settings identical across replicas.

### Coordination and deployment contract

Upgrade and restart **every API and worker node** with protection-aware code before admitting promotion; direct route lookups alone cannot fence an old binary. Data, routing and migration URLs must resolve to the same ordinary PostgreSQL endpoint/database. Equivalent ordinary DSNs are accepted conservatively; separate routing DBs remain supported for static routing but cannot promote. Direct/session-affine PostgreSQL connections are required for advisory session leases. Transaction-only pooling and ambiguous proxy/alias discovery are outside this deployment contract.

A logical operation holds a shared bank lease before route selection through all its connections, transactions, joined parallel branches and final buffer flush. Direct transactional store calls also take a native shared transaction advisory lock that lasts through the real outer commit/rollback. A fresh operation reads the committed route after acquiring protection, bypassing any stale checkout memo. Streams retain a lease until exhaustion/close/cancellation and scope ContextVars only during iteration steps. Direct entity buffers retain their lease until flush/discard. Already-open repeatable-read/serializable snapshots are rejected for routed access; use native READ COMMITTED and retry at a fresh boundary.

Delete and rename acquire ownership before sorted exclusive bank fences and core row locks. Full deletion cleans migration artifacts before recreation; rename requires neither key to be migrating. Ordinary shard maintenance coordinates through the same ownership namespace. Long requests/readers defer cutover instead of being killed; exclusive acquisition and publication have separate five-second budgets and affect only that bank.

The pending-key CDC, atomic cutover and resumable cleanup protocol is detailed in the [design document](DESIGN.md#online-promotion-and-recovery).
