# `pg-bank-sharding`

[English](README.md)

面向 **oh-my-hindsight** 的 PostgreSQL 按 Bank 分表扩展。该扩展在同一租户 Schema 内管理 8 张核心数据面表（`STORE_TABLES`）；默认 `EXT_PG_BANK_SHARDING_MODE=none` 保持新建 Bank 落在原生共享表（存量持久化路由始终优先），开启 `auto` 模式后采用三层存储模型——原生共享池（`pool 0`）、单向滚动共享池（`pool_0001..N`，每池上限 `pool_max_banks` 个 live Bank）与在线提升的专属分片（`bank_<hex>_*`），同时保留显式静态分流模式（`all_new`、`allowlist`）。

> **当前状态**：已实现（基于 `PostgresMemories` 子类的按 Bank 分表路由 + `_seams.py` + 运维 CLI + Docker wrapper）。

## 使用方式

通过 `omh-bootstrap` 启用扩展：

```sh
OMH_ENABLED_EXTENSIONS=pg_bank_sharding
EXT_PG_BANK_SHARDING_MODE=none      # none | auto | all_new | allowlist
```

主要环境变量：
- `EXT_PG_BANK_SHARDING_MODE`：`none`（默认）、`auto`、`all_new` 或 `allowlist`
- `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS`：`auto` 模式下单个共享池准入的 live Bank 上限（默认 `200`，达上限后零拷贝封口并开辟 `pool_NNNN_*`；设为 `0` 关闭）
- `EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST`：`allowlist` 模式下逗号分隔的租户 Schema 列表
- `EXT_PG_BANK_SHARDING_DATABASE_URL`：可选独立路由元数据数据库 URL（仅支持静态分流；在线提升与池化滚动扩容须同库）

运维 CLI（启用 `pg_bank_sharding` 时 `docker/omh-bin/hindsight-admin` 会自动桥接以下子命令）：
- `pg-bank-sharding-admin migrate`：执行核心迁移、扩展迁移以及独立分片与滚动池模板增量同步
- `pg-bank-sharding-admin rename-bank --from <old> --to <new>`：重命名共享、池化或分表 Bank 并同步路由表
- `pg-bank-sharding-admin reembed --schema <schema>`：对核心表、滚动池 `pool_*_memory_units` 与独立分片 `bank_*_memory_units` 执行在线 `embedding_next` 重嵌入
- `pg-bank-sharding-admin repair-vector-indexes [--schema <schema>]`：以 `CONCURRENTLY` 补建缺失或刚达阈值的分表向量索引
- `pg-bank-sharding-admin seal-pool --schema <schema>`：主动封口当前活跃共享池并立即开辟下一个 `pool_NNNN` 桶

## 文档

- [部署与运维指南（简体中文）](DEPLOYMENT.zh-CN.md) | [Deployment & Operations Guide (English)](DEPLOYMENT.md)
- [用户与接入使用指南（简体中文）](USAGE.zh-CN.md) | [User & Integration Guide (English)](USAGE.md)
- [设计文档（简体中文）](DESIGN.zh-CN.md) | [Design Document (English)](DESIGN.md)

## 在线提升与故障恢复

启用 `EXT_PG_BANK_SHARDING_MODE=auto` 后，同时提供两个正交上限：**宽度上限**（`EXT_PG_BANK_SHARDING_POOL_MAX_BANKS`，默认 `200`，满后零拷贝封口并开辟 `pool_NNNN_*`）与**深度上限**（`EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS`，默认 `500000`，将 `pool 0` 或 `pool_NNNN` 中的大 Bank 在线提升至专属 `bank_<hex>_*` 分片）。设置 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS=10000` 后，活跃 `memory_units` 小于 1 万行使用 B-tree 过滤和精确 top-N 距离排序，1 万至 50 万行在所属池表上使用局部 HNSW，达到 50 万行后提升至专属表和整表 HNSW。

| 配置 | 默认值 | 行为 |
| --- | --- | --- |
| `EXT_PG_BANK_SHARDING_MODE` | `none` | 默认 `none` 将新建 Bank 保留在原生共享表（既有路由不受影响）；设为 `auto` 启用三层滚动池化 + 在线提升，或使用 `allowlist`、`all_new` |
| `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS` | `200` | 单个活跃共享池的 live Bank 上限，达上限封口并开辟 `pool_NNNN`；`0` 关闭滚动池化 |
| `EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS` | `500000` | 至少间隔 10 分钟的两次限额活跃行采样（覆盖 `pool 0` 与 `pool_NNNN`）；`0` 关闭阈值准入 |
| `EXT_PG_BANK_SHARDING_MAX_CONCURRENT_MIGRATIONS` | `1` | 集群会话 advisory 槽位覆盖手动、自动及恢复的全部重工作 |
| `EXT_PG_BANK_SHARDING_MAX_SHARDED_BANKS` | `2000` | 统一容量上限，计入已发布独立分片 + 预留提升 + 活跃/封口滚动池；手动提升/`seal-pool` 告警后可超限，自动滚动池满时回退准入当前活跃池 |

```sh
pg-bank-sharding-admin promote-bank customer-a --schema public --dry-run
pg-bank-sharding-admin promote-bank customer-a --schema public
pg-bank-sharding-admin sharding-status --schema public
pg-bank-sharding-admin seal-pool --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_shared --schema public
pg-bank-sharding-admin set-bank-policy customer-a auto --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_sharded --schema public
```

Dry-run 展示全部 8 张表的行数和共享关系空间估计，不创建任务或影子表。 `pinned_shared` 阻止提升，手动操作前需显式变更策略；`pinned_sharded` 是持久化提升 意图，即使阈值为 0 或模式为 `none` 也生效。已发布分片不能设置 `pinned_shared`： 只支持单向提升，不提供在线降级。退役直接删除分片；确有降级需求时使用离线导出、 删除、导入。

持久化状态为 `preparing → backfilling → catching_up → cutting_over → cleaning_up → idle`；`failed` 保留错误、退避及未完成清理。调度器由存储 initialize/shutdown 生命周期驱动，API 与独立 Worker 都等待已解析 PostgreSQL 和迁移元数据后运行， 所有模式都执行恢复。发布前中断按共享表权威保守回滚，初始失败退避 900 秒；发布后 只能继续正向清理。状态命令展示策略、待执行意图、阶段、错误、退避及预留容量。 临时 CLI 存储不启动阈值扫描，各副本必须使用相同的容量配置。

### 协调与部署契约

启用池化滚动扩容或开始提升前，必须先将**全部 API 和 Worker 节点**升级并重启到支持 `'pooled'` 与保护机制的版本（滚动发版期间保持 `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS=0`）；仅靠直查路由无法阻止旧版本进程或安全路由 `'pooled'` 行。数据、路由、迁移 URL 必须解析为同一普通 PostgreSQL 端点和数据库；保守接受等价普通 DSN，独立路由库仍支持静态分流但不支持在线提升或滚动池化。会话租约要求直连或具有会话亲和性的 PostgreSQL；仅事务池及模糊代理/别名发现不属于此部署契约。

详见 [部署契约](DEPLOYMENT.zh-CN.md) 和 [协调/CDC 设计](DESIGN.zh-CN.md)。
