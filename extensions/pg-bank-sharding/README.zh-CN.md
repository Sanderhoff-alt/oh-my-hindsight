# `pg-bank-sharding`

[English](README.md)

面向 **oh-my-hindsight** 的 PostgreSQL 按 Bank 分表扩展。该扩展在同一租户 Schema 内按 Bank 拆分 8 张核心数据面表（`STORE_TABLES`），保持存量 Bank 留在原共享表不动，仅对新建 Bank 或新客户通过 `MemoriesExtension` 进行混合分流。

> **当前状态**：已实现（基于 `PostgresMemories` 子类的按 Bank 分表路由 + `_seams.py` + 运维 CLI + Docker wrapper）。

## 使用方式

通过 `omh-bootstrap` 启用扩展：

```sh
OMH_ENABLED_EXTENSIONS=pg_bank_sharding
EXT_PG_BANK_SHARDING_MODE=all_new   # none | all_new | allowlist
```

主要环境变量：
- `EXT_PG_BANK_SHARDING_MODE`：`all_new`（默认）、`none` 或 `allowlist`
- `EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST`：`allowlist` 模式下逗号分隔的租户 Schema 列表
- `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS`：可选进程内路由缓存 TTL（秒，默认 `0.0`，即直接复用当前异步连接查库；仅跨地域高 RTT 链路按需设为 `> 0`）
- `EXT_PG_BANK_SHARDING_DATABASE_URL`：可选独立路由元数据数据库 URL

运维 CLI（启用 `pg_bank_sharding` 时 `docker/omh-bin/hindsight-admin` 会自动桥接以下子命令）：
- `pg-bank-sharding-admin migrate`：执行核心迁移、扩展迁移及分表模板增量同步
- `pg-bank-sharding-admin rename-bank --from <old> --to <new>`：重命名共享或分表 Bank 并同步路由表
- `pg-bank-sharding-admin reembed --schema <schema>`：对核心表与各 `<prefix>_memory_units` 分表执行在线 `embedding_next` 重嵌入
- `pg-bank-sharding-admin repair-vector-indexes [--schema <schema>]`：以 `CONCURRENTLY` 补建缺失或刚达阈值的分表向量索引

## 文档

- [部署与运维指南（简体中文）](DEPLOYMENT.zh-CN.md) | [Deployment & Operations Guide (English)](DEPLOYMENT.md)
- [用户与接入使用指南（简体中文）](USAGE.zh-CN.md) | [User & Integration Guide (English)](USAGE.md)
- [设计文档（简体中文）](DESIGN.zh-CN.md) | [Design Document (English)](DESIGN.md)
