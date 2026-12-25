# `pg-bank-sharding` 用户与接入使用指南

[English](USAGE.md) | [部署与运维指南](DEPLOYMENT.zh-CN.md) | [设计文档](DESIGN.zh-CN.md)

面向应用接入方、SDK 使用者及 Control Plane Web UI 用户的说明文档，说明后端启用 `pg-bank-sharding` 后对 API 调用、行为语义与网页端使用的实际影响。

## 1. 核心结论

- **对 API、SDK 和网页端完全透明**：`pg-bank-sharding` 工作在后端存储路由层（`has_ui = False`），**不新增任何 HTTP 接口**，**不需要改任何客户端代码或 SDK**，也**不增加任何前端配置步骤**。
- **存量 Bank 零影响**：开启扩展前已经存在的 Bank 会保持留在共享表（`backend = 'shared'`），无需迁移也不停服。
- **自动三层弹性扩展（`EXT_PG_BANK_SHARDING_MODE=auto`，默认为 `none`）**：默认 `none` 关闭自动滚动切池与自动在线提升，同时遵守既有路由与租户当前活跃共享池（默认为原生 `pool 0`，若已由 `auto` 或手动 `seal-pool` 开出活跃 `pool_NNNN` 则落入该活跃池）；开启 `auto` 后，小 Bank 留在共享池（满池后零拷贝滚动开启新池 `pool_NNNN`），大 Bank 跨越阈值后在线无感提升至专属独立分片（`bank_<hex>_*`）。

## 2. 后端 HTTP API 与 SDK 使用表现

所有原生 `/v1/default/banks/{bank_id}/*` 接口（创建/删除 Bank、`retain`、`recall`、`reflect`、文档管理、`mental-models`、`operations`、`webhooks`、`export`/`import` 以及 MCP 工具）的请求格式和响应完全不变：

- **同一租户内混查（`GET /v1/default/banks`）**：原生共享池（`pool 0`）、滚动共享池（`pool_NNNN`）与独立分片（`bank_<hex>`）Bank 会无缝合并在同一份列表里，统计数与写入时间均准确无误。
- **删除 Bank 清理行为**：删除 `sharded` Bank 会直接 `DROP TABLE ... CASCADE` 销毁 8 张独立表；删除 `pooled` Bank 仅删除该 Bank 自身行与局部向量索引、不影响同池其他 Bank，并在已封口池清空最后一个 live/清理中 Bank 后自动回收该池表（原生 `pool 0` 永不删除）。
- **Bank 别名（`bank_aliases`）与关联知识库（`reflect`）**：由于控制面表与 `kb_*` 表依然在租户 Schema 内统一保存，全部功能照常使用。
- **监控标签差异**：启用后，独立分片 Bank 指标带有 `memories_backend="pg_bank_sharding:sharded"`，滚动共享池 Bank 带有 `memories_backend="pg_bank_sharding:pooled"`，原生共享 Bank 带有 `memories_backend="postgres"`。

### 使用时需要注意的 2 个边界

1. **删除 Bank 后用同名 `bank_id` 重建**：
   - 各副本直接在活跃 PostgreSQL 连接上查询最新路由，无跨副本缓存滞后窗口；删除任意 Bank（无论原为 `'shared'` 还是 `'sharded'`）后立即用同一 `bank_id` 重建，均会严格按当前分流策略分配。
2. **禁止直接用原生 SQL 改 `bank_id`**：
   - 如有改名需求，必须由运维执行分表感知的重命名命令（`hindsight-admin rename-bank --from <old> --to <new>`），确保路由表和分表行数据同步变更。

## 3. Control Plane Web UI 使用表现

- **无前端功能差异、无额外配置项**：扩展未注入额外 UI 页面或按钮（`has_ui = False`）。
- 网页端的 **Bank 切换、文档上传与列表（Documents）、记忆视图（Memories）、检索（Recall / Reflect）、任务进度（Operations）与统计（Stats）** 在共享与分表 Bank 上表现完全一致。
- 若需命令行备份/迁移（见 [DEPLOYMENT.zh-CN.md](DEPLOYMENT.zh-CN.md#4-升级备份与运维-clihindsight-admin--pg-bank-sharding-admin)），请务必通过包装过的 `hindsight-admin` 运行 `export-bank` / `import-bank`（全库备份请由运维使用 `pg_dump` 或物理快照）。

## 4. 在线提升对调用方的影响

当某个 Bank 被自动或手动在线提升至专属独立分片（`shared` / `pooled` → `sharded`）时，调用方无需做任何代码改动：

- **业务零中断、不强杀长请求**：拷贝、建索引与一致性校验全程在后台影子表进行；最终切换仅在单个 Bank 级别短暂阻塞（毫秒级，且有 5 秒保护预算），在途长请求或只读流不会被强杀，而是由系统自动延后切换并重试。
- **单向演进**：提升完成后数据永久留在专属分片，不提供在线降级；若 Bank 退役直接调用原生删除接口即可立即回收分片表。
- **运维配置与管理命令**：环境变量阈值、滚动升级顺序、`pg-bank-sharding-admin`（`promote-bank`、`sharding-status`、`seal-pool`、`set-bank-policy`）及 PostgreSQL 调优参数见 [部署与运维指南](DEPLOYMENT.zh-CN.md)；底层协调与 CDC 协议见 [设计文档](DESIGN.zh-CN.md)。
