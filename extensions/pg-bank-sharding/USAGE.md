# `pg-bank-sharding` User & Integration Guide

[简体中文](USAGE.zh-CN.md) | [Deployment Guide](DEPLOYMENT.md) | [Design Document](DESIGN.md)

Guide for application developers, SDK consumers, and Control Plane Web UI users interacting with a Hindsight deployment that has `pg-bank-sharding` enabled.

## 1. Key Takeaways

- **100% API, SDK, and Web UI Transparent**: `pg-bank-sharding` runs entirely behind Hindsight's `MemoriesExtension` seam (`has_ui = False`). It adds **zero new HTTP routes**, requires **zero SDK or payload changes**, and requires **zero Control Plane UI changes**.
- **Existing Banks Start Shared**: Banks created before activation start on shared core tables; manual promotion or consecutive automatic threshold samples can move them online.
- **New Banks Scale Isolatedly**: Under the explicit `all_new` policy (or `allowlist` for opted-in tenant schemas), newly created banks automatically receive dedicated `<prefix>_*` PostgreSQL tables and full-table vector indexes inside the tenant schema.

## 2. Backend HTTP API & SDK Behavior

All existing `/v1/default/banks/{bank_id}/*` endpoints (`PUT`, `DELETE`, `retain`, `recall`, `reflect`, `documents`, `mental-models`, `operations`, `webhooks`, `export`/`import`, MCP tools) behave identically from the caller's perspective:

- **Mixed-storage Bank Listing (`GET /v1/default/banks`)**: Shared and sharded banks inside the same tenant appear seamlessly in the same list with accurate `memory_count` / timestamps.
- **Instant Bank Deletion Cleanup**: Deleting a `sharded` bank drops its 8 dedicated tables immediately (`DROP TABLE ... CASCADE`), reclaiming disk space right away without leaving dead tuples on shared tables used by other customers.
- **Bank Aliasing (`bank_aliases`) & Linked Knowledge Banks (`reflect`)**: Continue working unchanged because `banks`, `bank_aliases`, `mental_models`, and `kb_*` remain unified in the tenant schema.
- **Metrics Dimension**: Prometheus metrics emitted by Hindsight's `memories_backend_for(bank_id)` helper carry `memories_backend="pg_bank_sharding:sharded"` on sharded banks and `memories_backend="postgres"` on shared banks.

### Operational Caveats Visible to API Callers

1. **Deleting & Recreating the Same `bank_id`**:
   - Under the default `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS=0.0`, route state is read directly on the active PostgreSQL connection with zero cross-replica staleness, so deleting any bank (`shared` or `sharded`) and recreating the same `bank_id` immediately follows the current sharding policy cleanly.
   - Only if an operator explicitly sets `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS > 0` (opt-in route caching for high-RTT links), deleted `'shared'` `bank_id`s stay pinned to `'shared'` and deleted `'sharded'` `bank_id`s should wait past the TTL window before reuse.
2. **Renaming a Bank (`rename-bank`)**:
   - Do **not** rename banks via raw SQL edits to core tables. Use the sharding-aware admin CLI (`hindsight-admin rename-bank --from <old> --to <new>`) so `<prefix>_*` rows and `_omh_pg_bank_sharding.bank_storage_routes` update together.

## 3. Control Plane Web UI Behavior

- No extra Web UI tabs, toggles, or setup steps are exposed (`has_ui = False`).
- All native Control Plane views (**Bank Selector**, **Documents**, **Memories**, **Recall**, **Reflect**, **Operations**, **Stats**) work out of the box across both `shared` and `sharded` banks.
- Per-bank portable transfer (`export-bank` / `import-bank`) via Admin CLI continues to work normally whenever invoked through `/app/omh-bin/hindsight-admin` or `omh-bootstrap` (note that `hindsight-admin backup` / `restore` is blocked on sharded schemas in favor of `pg_dump` / physical snapshots; see [DEPLOYMENT.md](DEPLOYMENT.md#4-database-upgrades-backups--admin-cli-operations)).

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

A logical operation holds a shared bank lease before route selection through all its connections, transactions, joined parallel branches and final buffer flush. Direct transactional store calls also take a native shared transaction advisory lock that lasts through the real outer commit/rollback. A fresh operation reads the committed route after acquiring protection, bypassing stale checkout memo and process cache. Streams retain a lease until exhaustion/close/cancellation and scope ContextVars only during iteration steps. Direct entity buffers retain their lease until flush/discard. Already-open repeatable-read/serializable snapshots are rejected for routed access; use native READ COMMITTED and retry at a fresh boundary.

Delete and rename acquire ownership before sorted exclusive bank fences and core row locks. Full deletion cleans migration artifacts before recreation; rename requires neither key to be migrating. Ordinary shard maintenance coordinates through the same ownership namespace. Long requests/readers defer cutover instead of being killed; exclusive acquisition and publication have separate five-second budgets and affect only that bank.

The pending-key CDC, atomic cutover and resumable cleanup protocol is detailed in the [design document](DESIGN.md#online-promotion-and-recovery).
