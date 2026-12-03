# `pg-bank-sharding`

[简体中文](README.zh-CN.md)

Per-bank PostgreSQL table sharding extension for **oh-my-hindsight**. It keeps all tables inside the tenant's existing PostgreSQL schema, leaves existing banks untouched on shared core tables, and routes newly created banks (or newly onboarded customers) to dedicated per-bank `STORE_TABLES` via `MemoriesExtension`.

> **Status**: Implemented (`PostgresMemories` per-bank PostgreSQL shard router + `_seams.py` + CLI + Docker wrapper).

## Usage

Activate the extension through `omh-bootstrap`:

```sh
OMH_ENABLED_EXTENSIONS=pg_bank_sharding
EXT_PG_BANK_SHARDING_MODE=all_new   # none | all_new | allowlist
```

Key environment variables:
- `EXT_PG_BANK_SHARDING_MODE`: `all_new` (default), `none`, or `allowlist`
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
