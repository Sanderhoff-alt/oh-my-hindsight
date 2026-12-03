# `pg-bank-sharding` 用户与接入使用指南

[English](USAGE.md) | [部署与运维指南](DEPLOYMENT.zh-CN.md) | [设计文档](DESIGN.zh-CN.md)

面向应用接入方、SDK 使用者及 Control Plane Web UI 用户的说明文档，说明后端启用 `pg-bank-sharding` 后对 API 调用、行为语义与网页端使用的实际影响。

## 1. 核心结论

- **对 API、SDK 和网页端完全透明**：`pg-bank-sharding` 工作在后端存储路由层（`has_ui = False`），**不新增任何 HTTP 接口**，**不需要改任何客户端代码或 SDK**，也**不增加任何前端配置步骤**。
- **存量 Bank 零影响**：开启扩展前已经存在的 Bank 会保持留在共享表（`backend = 'shared'`），无需迁移也不停服。
- **新建 Bank 自动物理隔离**：在默认 `all_new`（或 `allowlist` 命中的租户）策略下，新创建的 Bank 会自动获得专属的 `<prefix>_*` PostgreSQL 表和独立整表向量索引。

## 2. 后端 HTTP API 与 SDK 使用表现

所有原生 `/v1/default/banks/{bank_id}/*` 接口（创建/删除 Bank、`retain`、`recall`、`reflect`、文档管理、`mental-models`、`operations`、`webhooks`、`export`/`import` 以及 MCP 工具）的请求格式和响应完全不变：

- **同一租户内混查（`GET /v1/default/banks`）**：共享表 Bank 与分表 Bank 会正常合并在同一份列表里，统计数与写入时间均准确无误。
- **删除分表 Bank 即刻回收空间**：删除一个分表 Bank 会直接 `DROP TABLE` 销毁它的 8 张独立表，立刻释放磁盘空间，也不会像共享表删数据那样在公用表里留下大量死元组影响其他 Bank。
- **Bank 别名（`bank_aliases`）与关联知识库（`reflect`）**：由于控制面表与 `kb_*` 表依然在租户 Schema 内统一保存，全部功能照常使用。
- **监控标签差异**：启用后，分表 Bank 产生的指标带有 `memories_backend="pg_bank_sharding:sharded"` 标签，存量共享 Bank 则带有 `memories_backend="postgres"` 标签。

### 使用时需要注意的 2 个边界

1. **删除 Bank 后用同名 `bank_id` 重建**：
   - 在默认的 `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS=0.0` 下，各副本直接在活跃 PostgreSQL 连接上查询最新路由，无跨副本缓存滞后窗口；删除任意 Bank（无论原为 `'shared'` 还是 `'sharded'`）后立即用同一 `bank_id` 重建，均会严格按当前分流策略分配。
   - 仅当运维显式开启 `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS > 0`（高 RTT 链路可选缓存）时，已删 `'shared'` Bank 同名重建会保留 `'shared'`（防脑裂），已删 `'sharded'` Bank 建议等待超过 TTL 窗口或更换新 `bank_id`。
2. **禁止直接用原生 SQL 改 `bank_id`**：
   - 如有改名需求，必须由运维执行分表感知的重命名命令（`hindsight-admin rename-bank --from <old> --to <new>`），确保路由表和分表行数据同步变更。

## 3. Control Plane Web UI 使用表现

- **无前端功能差异、无额外配置项**：扩展未注入额外 UI 页面或按钮（`has_ui = False`）。
- 网页端的 **Bank 切换、文档上传与列表（Documents）、记忆视图（Memories）、检索（Recall / Reflect）、任务进度（Operations）与统计（Stats）** 在共享与分表 Bank 上表现完全一致。
- 若需命令行备份/迁移（见 [DEPLOYMENT.zh-CN.md](DEPLOYMENT.zh-CN.md#4-升级备份与运维-clihindsight-admin--pg-bank-sharding-admin)），请务必通过包装过的 `hindsight-admin` 运行 `export-bank` / `import-bank`（全库备份请由运维使用 `pg_dump` 或物理快照）。
