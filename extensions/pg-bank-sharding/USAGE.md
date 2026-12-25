# `pg-bank-sharding` User & Integration Guide

[简体中文](USAGE.zh-CN.md) | [Deployment Guide](DEPLOYMENT.md) | [Design Document](DESIGN.md)

Guide for application developers, SDK consumers, and Control Plane Web UI users interacting with a Hindsight deployment that has `pg-bank-sharding` enabled.

## 1. Key Takeaways

- **100% API, SDK, and Web UI Transparent**: `pg-bank-sharding` runs entirely behind Hindsight's `MemoriesExtension` seam (`has_ui = False`). It adds **zero new HTTP routes**, requires **zero SDK or payload changes**, and requires **zero Control Plane UI changes**.
- **Existing Banks Start Shared**: Banks created before activation start on shared core tables with zero downtime.
- **Automatic Three-Tier Scaling (`EXT_PG_BANK_SHARDING_MODE=auto`; default is `none`)**: By default (`none`), automatic rollover and promotion are disabled while existing routes and the tenant's current active shared pool remain authoritative (native `pool 0` by default, or an active `pool_NNNN` opened via `auto` or manual `seal-pool`). Under `auto`, small banks share pools (rolling over zero-copy to `pool_NNNN` when full), and large banks promote online to dedicated `<prefix>_*` shards transparently.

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

## 4. Caller Impact During Online Promotion

When a bank is promoted online to a dedicated shard (`shared` / `pooled` → `sharded`), callers require no code or workflow changes:

- **Zero Downtime, No Killed Requests**: Copy, index construction, and verification run on shadow tables in the background. Final cutover briefly fences only the target bank (bounded by a 5-second budget); long-running requests or readers are never killed and simply cause cutover to defer and retry cleanly.
- **One-Way Promotion**: Dedicated shards do not demote online; retiring a bank via the standard delete endpoint immediately drops its shard tables.
- **Operator Configuration & CLI**: Environment variables, rolling-upgrade order, `pg-bank-sharding-admin` commands (`promote-bank`, `sharding-status`, `seal-pool`, `set-bank-policy`), and PostgreSQL tuning are documented in the [Deployment Guide](DEPLOYMENT.md); coordination leases and CDC protocol details are in the [Design Document](DESIGN.md).
