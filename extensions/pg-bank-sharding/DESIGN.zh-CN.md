# `pg-bank-sharding` 设计文档

[English](DESIGN.md)

## 1. 背景与动机

在 Hindsight 默认的 PostgreSQL 架构中，多租户通过 **PostgreSQL Schema**（`TenantContext(schema_name=...)`）隔离不同租户，而同一个租户 Schema 下的所有 Bank 共用同一套 **29 张持久化业务/缓存表**，表内靠 `bank_id` 字段做逻辑隔离（另有 Schema 级的 `alembic_version` 用于记录迁移版本，本身即属于租户 Schema 粒度而非 Bank 粒度）。

### 1.1 同租户多 Bank 共享表清单（29 张表）

核心持久化表清单由 `hindsight_api/admin/cli.py` 的 `BACKUP_TABLES` 与 `bank_stats_cache` 共同构成：

| 分类 | 表名清单 | 数量 | Bank 隔离方式 |
| :--- | :--- | :---: | :--- |
| **核心记忆、文档与知识图谱（`STORE_TABLES`）** | `documents`、`chunks`、`memory_units`、`invalidated_memory_units`、`entities`、`unit_entities`、`entity_cooccurrences`、`memory_links` | 8 | 直接带 `bank_id` 列（其中 `unit_entities`、`entity_cooccurrences` 通过 `memory_units` / `entities` 外键级联归属） |
| **知识库专用（Knowledge Banks）** | `kb_documents`、`kb_passages`、`kb_passage_vectors`、`kb_staged_passages`、`kb_staged_passage_vectors` | 5 | `bank_id` 联合主键 |
| **二进制文件存储** | `file_storage` | 1 | `storage_key` 主键 + `data BYTEA`（启用 S3/GCS/Azure `FileStorage` 后为空表） |
| **Bank 控制面与路由配置** | `banks`、`bank_aliases`、`bank_stats_cache`、`directives`、`webhooks` | 5 | `bank_id` 列（`webhooks.bank_id` 可空，空值表示租户/全局级） |
| **精炼汇总与附件元数据** | `mental_models`、`mental_model_history`、`knowledge_pages`、`observation_history`、`attachments` | 5 | `bank_id` 列 |
| **强事务队列与运行日志** | `async_operations`、`graph_maintenance_queue`、`entity_maintenance_queue`、`audit_log`、`llm_requests` | 5 | `bank_id` 列（`audit_log` / `llm_requests` 的 `bank_id` 可空） |

### 1.2 为什么 `MemoriesExtension` 只接管 8 张表、其余 21 张表的归属与原因

Hindsight 没有把 29 张表打包交给单一扩展点，而是按照 **“重检索数据面卸载，控制面与事务状态留库”** 的原则拆成了 3 条正交存储线：

1. **8 张 `STORE_TABLES` → `MemoriesExtension`**：这 8 张表承载了随记忆数量线性/超线性膨胀的绝大部分数据，并直接支撑语义向量、BM25、图扩展、时序 4 路召回计算。`MemoriesExtension`（`hindsight_api/engine/memories/base.py`）将它们从原始 SQL 背后抽离出来，允许在不改动上层引擎的前提下替换存储布局或引擎。
2. **5 张 `kb_*` 表 → `KnowledgeStore`（`HINDSIGHT_API_KB_STORE_EXTENSION`）**：知识库类型 Bank 有独立的文档/段落/多向量写入与检索生命周期，由单独的 `KnowledgeStore`（`hindsight_api/knowledge/store.py`）接管。
3. **1 张 `file_storage` 表 → `FileStorage`**：原始附件二进制由独立的 `FileStorage` 抽象接管（支持 PG / S3 / GCS / Azure）。
4. **其余 15 张表 → 留在 PostgreSQL**：
   - **控制面锚点（`banks`、`bank_aliases`、`bank_stats_cache`、`directives`、`webhooks`）**：`banks` 是鉴权校验、异步任务、审计与删除级联的权威锚点表，且单 Bank 数据量极小；
   - **精炼状态与元数据（`mental_models`、`mental_model_history`、`knowledge_pages`、`observation_history`、`attachments`）**：属于归纳摘要或元数据指针，体量远小于底层 `memory_units` 与 `memory_links`；
   - **强事务队列与可过期日志（`async_operations`、`graph_maintenance_queue`、`entity_maintenance_queue`、`audit_log`、`llm_requests`）**：Worker 任务抢占高度依赖 PG 行锁与事务队列语义，而审计/请求日志受保留期清理策略控制。

如果强行让 `MemoriesExtension` 接管这 15 张表，任何分表或外部存储扩展都必须重新实现任务调度队列、配置路由、Webhook 与审计事务，既违背职责单一原则，也大幅抬高扩展复杂度。

### 1.3 同租户共享表的扩展性瓶颈

当单租户内 `Bank 数量 × 每 Bank 记忆数` 增长到一定规模时，所有 Bank 挤在同一套 8 张 `STORE_TABLES` 中会遇到 PostgreSQL 的结构性性能瓶颈（部分问题在上游已有明确记录）：
- **局部向量索引与查询规划开销**：每个 Bank 会在共享 `memory_units` 上建 3 个局部向量索引（`world` / `experience` / `observation`），数千个 Bank 时会迅速消耗锁表资源并拖慢查询规划（`#3485`、`#4615`）。
- **`HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS` 的价值与局限（及推荐保留的原因）**：内核提供了 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS` 阈值，让行数较少的小 Bank 不建局部向量索引，退化走 `(bank_id, fact_type)` B-tree + 排序。这对**留在共享表里的存量长尾小 Bank** 非常有价值，能够显著压低锁表和查询规划开销——因此**即使启用了 `pg-bank-sharding`，生产环境仍强烈建议保持开启正数阈值的 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS`，以保障存量 Bank 的性能**（新分表 Bank 因 `store_owned_for == True` 会自动跳过它，不受影响）。但它本身无法彻底解决扩展包要处理的问题：
  - 当超过阈值的大 Bank 本身达到数千个时，共享 `memory_units` 表上依然会堆积成千上万个局部向量索引；
  - 它无法缓解共享 B-tree / GIN（全文 `search_vector`、实体三元组）索引膨胀、冷热 Bank 挤占 Page Cache、整表级 `VACUUM` / `ANALYZE` 代价以及删除大 Bank 产生大量死元组的问题。
- **共享索引膨胀与 Vacuum 粒度过粗**：B-tree / GIN 索引与 `autovacuum` 均作用于整张共享大表（`memory_units`、`memory_links`、`entities`、`documents`、`chunks`），冷热 Bank 互相挤占缓存，删除大 Bank 会产生大量死元组。
- **为什么不能直接用 `TenantExtension` 按 Bank 拆 Schema**：按 Bank 拆独立租户 Schema 会破坏同租户下的跨 Bank 能力（`list_banks`、`bank_aliases`、`reflect` 联动 `knowledge_banks`），还会导致 29 张表的 Alembic 迁移倍增，并在数千 Schema 时触发后台轮询性能退化（`#5407`）。

`pg-bank-sharding` 的目标是在**保持 `upstream/hindsight/` 只读不改、且不引入第二套外部向量/图数据库**的前提下，在同租户 Schema 内按 Bank 拆分核心数据面表。

## 2. 目标与非目标

### 目标
1. **PG 同 Schema 内按 Bank 拆分数据面**：将 8 张核心记忆与图谱表（`STORE_TABLES`：`documents`、`chunks`、`memory_units`、`invalidated_memory_units`、`entities`、`unit_entities`、`entity_cooccurrences`、`memory_links`）按 Bank 拆分为独立的 `<prefix>_*` 分表，且仍位于该租户对应的 Schema 中。
2. **控制面表保持统一不动**：其余 21 张表（`banks`、`bank_aliases`、`bank_stats_cache`、`directives`、`webhooks`、`mental_models`、`mental_model_history`、`knowledge_pages`、`observation_history`、`attachments`、`async_operations`、`graph_maintenance_queue`、`entity_maintenance_queue`、`audit_log`、`llm_requests`、`kb_*`、`file_storage`）继续留在原租户 Schema 的共享表中，保证 `list_banks`、`reflect`、Worker 队列与内核迁移无缝运行。
3. **存量不动、增量分流**：存量 Bank 继续留在原共享表（`backend = 'shared'`），不做在线搬迁；仅对新创建的 Bank 或新接入客户分流到独立分表（`backend = 'sharded'`）。
4. **严格遵守非侵入原则**：不修改 `upstream/hindsight/` 任何源码，完全通过 `oh-my-hindsight` 扩展包与 `MemoriesExtension` 契约实现。

### 非目标
- v1 不包含针对存量大 Bank 的在线不停服搬迁与热切流（Backfill + Cutover）。
- 不接管 `kb_*`（`KnowledgeStore`）与 `file_storage`（`FileStorage`），这两部分沿用各自独立的扩展抽象。
- v1 不做跨库或跨节点分库，分表均位于租户所在的 PostgreSQL Schema 内。

## 3. 总体架构

`pg-bank-sharding` 通过 `ExtensionPackageManifest`（`id = "pg_bank_sharding"`）注册一个混合路由型 `MemoriesExtension` 实现 `ShardedPostgresMemories`。

```mermaid
flowchart TD
    Req["API / Worker 请求 (tenant_schema, bank_id)"] --> Router["ShardedPostgresMemories.store_owned_for(bank_id)"]
    Router --> RouteDB[("_omh_pg_bank_sharding.bank_storage_routes")]
    RouteDB -->|"backend = 'shared' (存量 Bank)"| Shared["sql_memories() -> {tenant_schema}.memory_units 等原表"]
    RouteDB -->|"backend = 'sharded' (新分流 Bank)"| Sharded["_pg_sharded SQL -> {tenant_schema}.{prefix}_* 分表"]
    Req --> Control["控制面读写 -> {tenant_schema}.banks / async_operations / mental_models"]
```

### 混合路由的关键契约
- **类属性 `store_owned = False`**：遵循上游混合路由约定（`bank_utils.py`），确保同一个租户 Schema 内同时存在共享与分表 Bank 时，内核 `migrations.py` 保留 `mental_models` 的全文与向量索引不被误删。
- **实例方法 `store_owned_for(bank_id)`**：
  - 存量 `'shared'` Bank 返回 `False` → 直接委托给内核 `sql_memories()`（`PostgresMemories`），向量索引行为遵循内核 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS`。
  - 分表 `'sharded'` Bank 返回 `True` → 内核自动跳过在共享 `memory_units` 表上为其建空局部向量索引，所有 `STORE_TABLES` 的读写与 4 路召回路由到 `<prefix>_*`。

### 架构选型探讨：应用层扩展分表 vs 外挂分库分表 DB Proxy
从第一性原理出发，在 PostgreSQL 前外套一层通用 SQL 改写式分库分表 Proxy 并不适合 Hindsight 的负载特征与 `oh-my-hindsight` 的非侵入原则：
1. **双向耦合困境**：使用 Proxy 时，要么 Proxy 必须深度耦合 Hindsight 专属语义（`LIKE` 动态建表、组内级联外键、`pg_catalog` 模板增量同步、`embedding_next` 在线重嵌入与触发器守卫），沦为用另一套中间件重写的半个引擎；要么就必须反过来修改 Hindsight 的建表 DDL 与查询去适配 Proxy 的固定分桶语法——不仅直接违背“不修改 `upstream/hindsight/` 内核”的约束，也丧失了 `DROP TABLE` 物理回收与存量免迁移平滑共存的能力。
2. **对 PG 原生扩展与复杂 SQL 脆弱**：四路召回和运维大量依赖 `pgvector`/`vchord`/`pg_search`/`pgroonga` 专有操作符、`tsvector` 生成列、`unnest(...)` CTE 批量写、`SET LOCAL` 会话参数、`CONCURRENTLY`、`xmin` 乐观锁以及 `pg_catalog` 自省查询，通用 L7 SQL Proxy 极易在此类语法上解析失败或散射广播退化。
3. **跨节点演进无需引入 SQL 改写 Proxy**：在单机算力上限内，应用层分表实现了零额外网络跳数与零解析损耗的物理隔离；未来真正突破单台 PG 上限时，只需做**租户级 PG Cell 拆分**，或在 `bank_storage_routes` 增加 `node_id`/`shard_dsn` 由扩展维护**应用层直连多池映射**，即可在不引入 SQL Proxy 的前提下水平扩展。

## 4. 路由元信息与防脑裂设计

### 4.1 独立 Schema 管理路由表
遵守 `oh-my-hindsight` 的数据库迁移隔离规范，路由表放在扩展专属 Schema `_omh_pg_bank_sharding` 下，由扩展自管的 Alembic 配置（`version_table="alembic_version_ext_pg_bank_sharding"`）自动创建升级，**禁止建立指向内核 `banks` 表的物理外键**：

```sql
CREATE SCHEMA IF NOT EXISTS _omh_pg_bank_sharding;

CREATE TABLE IF NOT EXISTS _omh_pg_bank_sharding.bank_storage_routes (
    tenant_schema         TEXT NOT NULL,
    bank_id               TEXT NOT NULL,
    backend               TEXT NOT NULL CHECK (backend IN ('shared', 'sharded', 'deleted')),
    table_prefix          TEXT,
    synced_core_revision  TEXT,
    shard_schema_version  INTEGER NOT NULL DEFAULT 0,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_schema, bank_id),
    UNIQUE (tenant_schema, table_prefix)
);
```

*（注：PostgreSQL 的 `UNIQUE` 约束允许存在多个 `NULL` 值，因此 `'shared'` 行的 `table_prefix` 留空互不影响，而同一 `tenant_schema` 下的 `'sharded'` 行则严格保证前缀唯一。Schema 采用下划线系统保留风格 `_omh_` 开头可大幅降低与普通租户 Schema 撞名的风险；若业务允许用户自定义无前缀租户 Schema 名，建议在 `TenantExtension` 中同步将 `_omh_*` 列为保留前缀。）*

### 4.2 创建即固化归属（防脑裂机制）
1. **使用 `(get_current_schema(), bank_id)` 复合键**：由于 `MemoriesExtension.store_owned_for(bank_id)` 签名不传 `schema`，Router 内部必须通过 `hindsight_api.schema_context.get_current_schema()` 获取当前租户 Schema，彻底隔离不同租户下的同名 `bank_id`（例如 `default`）。
2. **存量 Bank 兜底规则**：
   - 上线前已存在于 `"<tenant_schema>".banks` 的 Bank，一律视作 `'shared'`（可上线时预登记，也可在运行时查无路由记录但 `banks` 表已存在时现场补记为 `'shared'`）。
   - 任何分流开关或租户白名单配置**只决定“尚未存在于路由表的新建 Bank”写入哪种归属**；策略开关变更绝不会改变老 Bank 既有的路由归属。
3. **建表先于建 Bank 行与无冲突前缀分配**：
   - Hindsight 在 `create_bank` 和首次 `retain` 懒创建时，都会在写入 `banks` 行**之前**调用 `ensure_bank_storage(bank_id)`。
   - 对 `'sharded'` Bank，`ensure_bank_storage(bank_id)` 在内部小循环中完成前缀分配，**不需要上层重试 `create_bank`**：
     1. 随机生成 `candidate = f"bank_{secrets.token_hex(4)}"`，执行 `INSERT INTO ... VALUES (...) ON CONFLICT DO NOTHING RETURNING table_prefix`；
     2. 若返回 `candidate`，则分配成功，继续建表；
     3. 若返回 `None`，立即查询 `SELECT table_prefix FROM ... WHERE tenant_schema = $1 AND bank_id = $2`：若查到行，说明另一并发请求刚刚为同一个 Bank 写入了路由（直接复用该前缀）；若没查到行，说明是 `UNIQUE (tenant_schema, table_prefix)` 发生随机碰撞，原地 `continue` 换新 `secrets.token_hex(4)` 重插即可。
4. **跨进程路由一致性（API + Worker）**：
   - 阶段一在同步 `store_owned_for` 约束下的跨进程缓存方案，以及阶段二随 `#7072` 合入后移除路由缓存的演进路径，见 [第 4.3 节](#43-跨进程路由查询与上游-7072-演进路线)。

### 4.3 跨进程路由查询与上游 `#7072` 演进路线

路由归属持久化在 PostgreSQL（`_omh_pg_bank_sharding.bank_storage_routes`）中，但当前上游仍通过同步方法 `MemoriesExtension.store_owned_for(bank_id) -> bool` 做分发判断。与 [第 6 节](#6-sql-执行适配层与上游演进路线) 对应，路由查询同样按两个阶段演进：

- **阶段一（上游 `#7072` 合入前 —— 进程内有界 LRU + 可配置短 TTL）**：
  - **为什么阶段一必须做进程内缓存**：在 Python `asyncio` + `asyncpg` 体系下，同步方法 `store_owned_for(bank_id)` 无法 `await` 查询 PostgreSQL；而上游会在 HTTP、MCP、`hindsight-worker`、`maintenance.py`、Admin CLI 五个独立入口以及 `list_banks`、`create_bank_vector_indexes`、`delete_bank` 中**先于** `MemoriesExtension` 异步方法调用它。在不修改 `upstream/hindsight/` 的前提下，无法靠统一拦截所有入口往 `ContextVar` 预填状态。
  - **实现方案**：
    - 维护按 `(tenant_schema, bank_id)` 分键的进程内 `OrderedDict` LRU 缓存（如 `max_entries = 4096`），并配置可调短 TTL（`EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS`，默认 `30.0`，对齐上游 `DEFAULT_BANK_INFO_CACHE_TTL_SECONDS`；设 `<= 0` 则关闭缓存，在 miss 时退化为独立线程兜底同步点查，供测试与紧急止血使用）。
    - **不引入** 后台定时轮询或 `LISTEN/NOTIFY`（注意 `asyncpg` 归还连接池时会执行 `UNLISTEN *`）。
    - 在 `drop_bank_storage` 与路由写入时主动对本进程调用 `invalidate()`，并将已删分片路由改写为 `backend = 'deleted'` 墓碑（清空 `table_prefix`），防止并发 Worker 在删除重建窗口期将其误判为历史 `'shared'` Bank。
  - **运维约束**：阶段一（`#7072` 合入前）对已提交的 `'shared'` 路由保持不可变（即使删库重建同名 `bank_id` 仍留在共享表，待阶段二取消跨进程缓存后再放开），以彻底避免另一节点在 30s TTL 缓存窗口内静默将新写入劈叉进共享表；需迁出共享表的场景建议使用新的 UUID 类 `bank_id`。

- **阶段二（上游 [#7072](https://github.com/vectorize-io/hindsight/issues/7072) 合入后 —— 复用活跃 `conn` 异步直查，移除路由缓存）**：
  - 待上游开放 `async def table_resolver_for(bank_id, *, conn=None)`，并将共享表假定（局部向量索引、`list_banks` 聚合、删库清理）从同步 `store_owned_for(bank_id)` 解耦后：
    1. **默认移除跨进程 LRU/TTL 路由缓存**（默认 `TTL = 0`），彻底消除跨进程不一致窗口、删后同名重建静默劈叉以及 `bank_id` 命名约束。
    2. **复用当前 `conn` + 同连接/同请求内去重**：`table_resolver_for` 直接利用上层已拿到的 `conn` 执行一次主键点查（`PRIMARY KEY (tenant_schema, bank_id)`），**不额外占用连接池连接**，并在该连接/请求生命周期内复用结果（`list_banks` 使用 `WHERE tenant_schema = $1 AND bank_id = ANY($2)` 批量查询）。相比 Hindsight 的 LLM/Embedding/4 路召回耗时，同可用区内网一次亚毫秒级主键点查可以忽略不计。
    3. **高 RTT 场景按需保留开关**：仅当部署在跨地域高 RTT 广域网或跨可用区托管 PG 上、且实测单次点查 RTT 成为热点读瓶颈时，才按需开启 `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS > 0`。

## 5. 单 Bank 8 张分表的生命周期（`<prefix>_*`）

### 5.1 表名命名规范与 Bank 关联方式

PostgreSQL 标识符（表名、索引名、约束名）上限为 **63 字节**，且用户传入的 `bank_id` 可能较长、包含特殊字符，甚至后续被 `hindsight-admin rename-bank` 改名。

1. **前缀生成规则（`table_prefix`）**：
   - 当新建 Bank 被分配为 `'sharded'` 时，通过 `f"bank_{secrets.token_hex(4)}"` 生成不可变的 **13 字符** 前缀 `bank_<8_hex>`（如 `bank_3f8a9c12`），并依靠 `UNIQUE (tenant_schema, table_prefix)` 保证同 Schema 绝对唯一。
   - 该 Bank 的 8 张表统一使用这个前缀：
     - `bank_<8_hex>_documents`（23 字符）
     - `bank_<8_hex>_chunks`（20 字符）
     - `bank_<8_hex>_memory_units`（26 字符）
     - `bank_<8_hex>_invalidated_memory_units`（38 字符，最长表名）
     - `bank_<8_hex>_entities`（22 字符）
     - `bank_<8_hex>_unit_entities`（27 字符）
     - `bank_<8_hex>_entity_cooccurrences`（34 字符）
     - `bank_<8_hex>_memory_links`（26 字符）
   - 内核 `STORE_TABLES` 中目前最长的索引/外键名是 44 字符（`fk_entity_cooccurrences_entity_id_1_entities`），直接拼接 `<prefix>_` 后为 `13 + 1 + 44 = 58 <= 63` 字节。**因此所有派生索引与外键名都可直接原样加 `<prefix>_` 前缀，无需额外维护缩写映射表，也不会触发 PG 截断。**

2. **这 8 张表如何与具体的 Bank 关联**：
   - **路由表映射（运行时寻址）**：`_omh_pg_bank_sharding.bank_storage_routes` 中持久化记录 `(tenant_schema, bank_id) -> table_prefix`。运行时 `resolve_table(schema, bank_id, logical_table)` 根据路由记录拿到 `table_prefix`，把逻辑表名解析为 `"<schema>"."<table_prefix>_<logical_table>"`。
   - **行内保留 `bank_id` 列（数据与运维层面）**：8 张分表通过 `LIKE` 克隆原表，因此表内依然保留原生的 `bank_id` 列及主键结构。上层 SQL 中的 `WHERE bank_id = $1` 过滤条件无需修改即可直接命中，同时 DBA 在数据库里直接查看任意一张 `bank_*` 表时，也能从数据行中直接看到它所属的 `bank_id`。

### 5.2 建表与索引（`ensure_bank_storage`）
对 `backend = 'sharded'` 的 Bank，在当前 `"<tenant_schema>"` 下幂等执行：
1. **克隆同 Schema 模板表结构**：利用内核 Alembic 在同一 Schema 下维护的 8 张原版空表作为模板，通过 PostgreSQL `CREATE TABLE IF NOT EXISTS ... (LIKE ...)` 克隆：
   - `documents`、`chunks`、`memory_units`、`invalidated_memory_units`、`entities`、`unit_entities`、`entity_cooccurrences`、`memory_links`。
   - 复制默认值、检查约束、普通索引与生成列（`INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES INCLUDING GENERATED`），将派生索引/约束名全部加上 `<prefix>_` 前缀以防同 Schema 冲突，并过滤掉模板表上可能存在的局部向量索引。
   - **建表并发防重入**：同一新建 `bank_id` 若并发到达两次首次 `retain`，会同时进入 `ensure_bank_storage(bank_id)`；PG 中并发执行相同表名的 `CREATE TABLE IF NOT EXISTS` 可能触发 `pg_type_typname_nsp_index` 主键冲突，因此需按 `(tenant_schema, bank_id)` 加 PG Advisory Lock（如 `pg_advisory_xact_lock`）串行化建表。
2. **补建组内 `ON DELETE CASCADE` 外键**：
   - PG 的 `LIKE` 不会复制外键约束。
   - **禁止建指向 `"<tenant_schema>".banks` 的外键**（否则 `hindsight-admin restore` 执行 `TRUNCATE banks CASCADE` 时会级联清空分表，且 `scripts/check_extension_hygiene.py` 也明令禁止 SQL `REFERENCES` 指向内核表）。
   - **必须补建同组 8 张表之间的级联外键**，确保单删文档/单删记忆与内核行为一致：
     - `<prefix>_chunks` → `<prefix>_documents`
     - `<prefix>_memory_units` → `<prefix>_documents`
     - `<prefix>_unit_entities` → `<prefix>_memory_units` & `<prefix>_entities`
     - `<prefix>_entity_cooccurrences` → `<prefix>_entities`
     - `<prefix>_memory_links` → `<prefix>_memory_units`（`DEFERRABLE INITIALLY DEFERRED`，与内核一致）& `<prefix>_entities`
3. **建立整表级向量索引**：
   - 通过 `hindsight_api._vector_index.configured_vector_extension()` 与 `index_using_clause(...)` 匹配部署配置的 `HINDSIGHT_API_VECTOR_EXTENSION`（`pgvector` / `pgvectorscale` / `vchord`）。由于 `ensure_bank_storage` 时分表还是空表，在建表事务内直接执行 `CREATE INDEX IF NOT EXISTS` 即可瞬时完成（无需 `CONCURRENTLY`；若后端为 `scann`，可按最小行数策略延后建立），且不再需要 `WHERE bank_id = ...` 局部索引谓词。

### 5.3 删表回收（`drop_bank_storage`）
删除 `'sharded'` Bank 时：
1. 按依赖逆序执行 `DROP TABLE IF EXISTS "<schema>"."<prefix>_<table>" CASCADE`，物理空间秒级回收，无死元组和 `VACUUM` 残留压力。
2. 将 `_omh_pg_bank_sharding.bank_storage_routes` 对应记录标记为 `backend = 'deleted'`（置空 `table_prefix` 与 `synced_core_revision`）并清理进程内缓存。

## 6. SQL 执行适配层与上游演进路线

内核 `PostgresMemories`（`hindsight_api/engine/memories/postgres.py`）与 `engine/memories/pg/` 其实大部分已经按 `fq_table: Callable[[str], str]` 参数化，只剩少量硬编码点：
- **12 个已接收 `fq_table` 的 `pg/` 模块**：`banks.py`、`consolidation.py`、`counts.py`、`curation.py`、`documents.py`、`engine_curation.py`、`expand.py`、`graph.py`、`reads.py`、`retain.py`、`transfer.py`、`writes.py`（另有 `admin.py` 接收 `fq_table_explicit`）。
- **4 个直接导入 `fq_store_table` 的 `pg/` 模块**：`recall.py`、`links.py`、`link_expansion.py`、`entity_resolver.py`。
- **2 个直接解析 `memory_units` 的 `DataAccessOps` 方法**：`DataAccessOps._get_mu_table()`（位于 `engine/db/ops.py`，供 `insert_facts_batch` 使用）与 `PostgreSQLOps.bulk_insert_links()`（位于 `engine/db/ops_postgresql.py`）。

在当前 `upstream/hindsight/` 只读不改的前提下：
- **阶段一（当前完整 `store_owned` PG 分表适配器）**：
  - 对 `backend = 'shared'`（`store_owned_for(bank_id) == False`），直接委托给内置 `hindsight_api.engine.memories.sql_memories()`。
  - 对 `backend = 'sharded'`，由于 `store_owned_for(bank_id) == True` 会引导内核走“外部存储（store-owned）”分支而非 SQL `orchestrator.py` 分支，扩展内的适配层（`pg_bank_sharding._pg_sharded`）**不仅要做表名映射（`resolve_table`），还必须补齐 `PostgresMemories` 未实现的 store-owned 契约**：
    1. **自持连接池与懒初始化**：`store_owned_for == True` 时，`memory_engine.py` 传入扩展方法的 `conn` 参数是 **`None`**（`yield None`）；同时 `create_memories()` 不传 `ExtensionContext`（`self._context` 为 `None`），且 `init_memories()` 与 `start_pg0()` **并发执行**。因此 `ShardedPostgresMemories` **严禁**在 `initialize()` 里强连数据库，必须在首次访问数据库时**懒初始化**自己的 `asyncpg` 连接池（通过 `resolve_database_url` 解析 `EXT_PG_BANK_SHARDING_DATABASE_URL` 或 `get_config().database_url`）。
    2. **补齐 Store-owned Retain 与文档接口**：实现 `begin_retain()` / `RetainSession`（`add(RetainDocumentPart)`、`commit()`、`abort()`）、`retain()`、`put_document()`、`put_documents()`、`get_document_record()`、`get_document_records()`、`document_content_hash()`、`delete_document_record()`、`set_document_*()` 以及 `get_chunk_text()` / `get_chunk_texts()` / `list_chunk_texts()`，在自有连接池事务内通过 `_pg_sharded` 将文档、分块、实体消歧（`EntityResolver`）、Facts 与图边写入 `<prefix>_*` 分表。
    3. **补齐写入、编辑与导出接口**：实现 `delete_where(bank_id, DeletePredicate)`、`delete_facts()`、`update_memories()`、`apply_edit()`（接收原始实体名并在 `<prefix>_entities` 中解析创建）以及 `scan_memories()`（按 `export_bank` 要求内联返回 `entity_ids`）。
    4. **接管 Mental Models & Knowledge Pages 检索（`index_pages` / `search_pages*`）**：当 `store_owned_for == True` 时，内核会停止更新 PG 页面向量列并改调扩展的 `index_pages`、`delete_pages`、`search_pages`、`search_pages_semantic`（及 `*_knowledge_pages`）。由于 `mental_models` 和 `knowledge_pages` 本身仍在同租户 Schema 的 PG 原表中，这组方法可直接回写并查询 `<tenant_schema>.mental_models` / `knowledge_pages`，无需另建索引表。
    5. **严格区分数据面表与控制面表**：混合函数（如 `writes.delete_stale_observations`、`engine_curation.purge_bank_rows`）会在同一次调用中同时访问 `STORE_TABLES` 与控制面表（`observation_history`、`attachments`、`graph_maintenance_queue`、`entity_maintenance_queue`）。`resolve_table` **只对 `table_name in STORE_TABLES` 改写为 `"<schema>"."<prefix>_<table>"`**，其余表原样解析为 `"<schema>"."<table>"`。
- **阶段二（上游 [#7072](https://github.com/vectorize-io/hindsight/issues/7072) 合入后）**：
  - 待上游为 `PostgresMemories` 开放 `async table_resolver_for(bank_id, *, conn=conn)` 钩子，并将共享表假定从同步 `store_owned_for` 解耦后：
    1. 移除 `_pg_sharded` 副本，直接继承官方 `PostgresMemories` 并覆写 `table_resolver_for`。
    2. 取消阶段一的跨进程 LRU/TTL 路由缓存（默认 `TTL = 0`），改为复用当前 `conn` 直接查路由并在连接/请求周期内去重（见 [第 4.3 节](#43-跨进程路由查询与上游-7072-演进路线)）。
    3. 随着共享表检查从 `store_owned_for` 解耦，一并移除 `RetainSession`、`index_pages` / `search_pages*`、`delete_where` 与自持连接池适配代码。

## 7. 表结构滚动升级方案（三段式演进与模板自动 Diff）

扩展自身的元数据表（`_omh_pg_bank_sharding.bank_storage_routes`）与按 Bank 动态生成的 `<prefix>_*` 分表遵循严格的三段式升级顺序（**内核 Alembic → 扩展 Alembic → 分表演进**），并在服务启动钩子（`run_migrations_and_sync`）和运维 CLI（`pg-bank-sharding-admin migrate` / `hindsight-admin run-db-migration`）中保持完全一致：

1. **阶段 1 — 内核 Alembic（`"<tenant_schema>".alembic_version`）**：先将各租户 Schema 下的 8 张共享模板表升级到最新上游 head。`_get_core_alembic_revision()` 按 `ORDER BY version_num` 读取并拼接全部行（单行时值不变，多行时保持确定性），避免混入外部原生分支时锚点抖动。
2. **阶段 2 — 扩展自管 Alembic（`_omh_pg_bank_sharding.alembic_version_ext_pg_bank_sharding`）**：在 `MANIFEST.migration_hook`（`pg_bank_sharding.upgrade:run_migrations_and_sync`，与 `migration_versions` 互斥）中首先调用 `await run_extension_migrations(...)`，复用共享 `_alembic_env` 与 `(0x4F4D48, objid)` Advisory Lock，对路由库（与内核合库或通过 `EXT_PG_BANK_SHARDING_DATABASE_URL` 独立分库）执行迁移，确保路由表新增追踪列（如 `0002_add_shard_schema_version`）在阶段 3 之前就绪。
3. **阶段 3 — 按 Bank 分表演进（线性 `ShardStep` + 模板 Diff）**：
   - 按需对齐空模板表 `memory_units` 的非默认向量维度并保留 `mental_models` 向量索引；
   - 分别持有业务库连接 `data_conn` 与路由库连接 `route_conn`（同库自动复用），对每个已建表的 `'sharded'` 路由按固定顺序执行：
     1. **线性定向步骤（`shard_steps.py`）**：严格按 `1..N` 顺序执行 `step.version > route.shard_schema_version` 的 `ShardStep`，每完一步立刻在 `route_conn` 落盘 `shard_schema_version`，支持按 Bank + 按 Step 精确断点续跑；新建（及墓碑复活重建）的 Bank 在分配路由时直接打上 `latest_shard_schema_version()`，永不误跑历史步骤；
     2. **模板元数据 Diff 收口**：若 `steps_applied == 0`、`synced_core_revision == core_revision` 且向量维度一致，直接 $O(1)$ 跳过；否则对比模板表与分表的 `pg_attribute`、`pg_attrdef`、`pg_constraint`、`pg_index`，幂等补齐新增列（含默认值与 `GENERATED` 列）、安全的 `varchar(N) -> text` 拓宽、缺失约束与非向量索引（在 autocommit 连接上执行 `CREATE INDEX CONCURRENTLY IF NOT EXISTS`，跳过 `idx_mu_emb_*`），完成后更新 `synced_core_revision`。
4. **模板 Diff 的明确能力边界（何时必须补 `ShardStep` 或 CLI 迁移）**：
   模板 Diff 本质上是**只增不减的 DDL 结构补齐器**，不覆盖以下 5 类场景：
   - **存量数据回填与列重命名**（`UPDATE` 历史行、`RENAME COLUMN`）；
   - **删列、非 `varchar -> text` 的列类型变更、已有列属性调整**（`DROP COLUMN`、`int -> bigint`、修改已有列 `DEFAULT` / `NOT NULL` / `GENERATED` 表达式；新增「`NOT NULL` 且无 `DEFAULT`」的列会省略 `NOT NULL` 以保护存量分表）；
   - **约束/索引删除或同名修改，以及非内部 Trigger**（或存量数据违背新增 `UNIQUE`/`CHECK` 约束）；
   - **超出固定 8 张 `STORE_TABLES` 的表级变更**（上游新增/重命名第 9 张核心存储表需同步更新 `SHARD_TABLE_ORDER` 与 SQL 适配层）；
   - **带数据分表的 Embedding 维度或全文检索后端切换**（须走在线 `pg-bank-sharding-admin reembed` 或重建流程）。
5. **三道 CI 演进门禁**：
   - **上游审计基线门禁（`test_shard_evolution_and_parity.py`）**：钉死 `VERIFIED_UPSTREAM_ALEMBIC_HEADS` 并校验 `set(SHARD_TABLE_ORDER) == set(STORE_TABLES)`；上游一旦新增迁移文件或漂移 `STORE_TABLES`，CI 立即红灯并列出新增迁移文件倒逼审查。
   - **真实 PG 全量 `pg_catalog` 对账与混合演进测试（`test_shard_evolution_and_parity.py`）**：在真实 PG 上跑完上游全部迁移后，对 8 张分表与模板表做双向全量目录对账（列、约束、普通索引、向量索引、非内部 Trigger），并覆盖仅升插件（`0001 → 0002` 与仅插件 `ShardStep`）、双线叠加跳升、新建 Bank 跳过历史步骤、中途失败按 Step 断点续跑、墓碑删后重建及路由表独立分库场景。
   - **扩展 Alembic 静态合规门禁（`scripts/check_extension_hygiene.py --migration-hygiene`）**：强校验独立 `alembic_version_ext_*`、零核心表外键、无环单 head 图结构，以及滚动发布安全的 Expand-and-Contract `upgrade()`。

## 8. 配套钩子与运维注意事项

1. **必须补齐的接口与聚合钩子**：
   - 完整实现或代理 `hindsight_api/engine/memories/base.py` 中 `MemoriesExtension` 定义的全部契约（含全部 29 个 `@abstractmethod`）。
   - 实现 `count_memories_many`、`last_write_at_many`、`last_document_at_many`，支持管理台 `list_banks` 混排展示存量 Bank 与分表 Bank。
   - 实现 `count_consolidation_backlog`，供 `engine/maintenance.py` 扫描分表 Bank 中的待合并记忆。
   - 实现 `backend_name_for(bank_id)`（分表返回 `"pg_bank_sharding:sharded"`、共享表返回 `"postgres"`），便于指标监控区分。
2. **备份、恢复与 `hindsight-admin` 命令兼容性**：
   - **`backup` / `restore`**：两者均只认静态 `BACKUP_TABLES`（与 `bank_stats_cache`）；`backup` 会漏掉 `<prefix>_*` 分表与 `_omh_pg_bank_sharding.bank_storage_routes`，`restore` 会导致分表 Schema 撕裂。全库备份统一使用 PG 原生 `pg_dump` 或物理快照（Snapshot + PITR），单 Bank 导入导出使用基于 `MemoriesExtension` 的 `export-bank` / `import-bank`（`bank_transfer`）。
   - **`hindsight-admin reembed`**：`admin/reembed.py` 硬编码只处理静态表 `("memory_units", "mental_models")`，不会重嵌任何 `<prefix>_memory_units` 分表。分表部署在线更换 Embedding 模型/维度时，应使用扩展自带的分表重嵌子命令（沿用同样 `embedding_next` + `CONCURRENTLY` 思路逐分表执行）。
   - **`hindsight-admin rename-bank`**：会扫描 `<tenant_schema>` 内所有带 `bank_id` 列的表（会改写 `<prefix>_*` 行内 `bank_id`），但**不会**更新位于 `_omh_pg_bank_sharding` 的 `bank_storage_routes`。应对分表 Bank 禁止原生改名，或通过扩展侧同步更新路由表。
   - **`hindsight-admin run-db-migration`**：只运行内核 Alembic 迁移，不触发 `OmhLifecycleBridgeHttpExtension` 的 `migration_hook`。若 API 开启自动迁移（`run_migrations=True`）启动无影响；若生产关闭在线迁移（`HINDSIGHT_API_RUN_MIGRATIONS_ON_STARTUP=false` / `OMH_SKIP_MIGRATIONS=true`）并由独立预迁移 Job 发布，则须同步执行扩展迁移命令。
   - **扩展加载前提与双层 CLI 包装方案（扩展子命令 + `/app/omh-bin/hindsight-admin`）**：`export-bank`、`import-bank`、`repair-bank`、`run-db-migration` 等命令会调用 `get_memories()` 读取环境变量中的扩展配置，因此必须经 `omh-bootstrap` 启动（裸跑原生 `hindsight-admin` 会回退为默认 `PostgresMemories`，导致 `export-bank` 导出空包、`repair-bank` 在共享 `memory_units` 上误建大量空局部向量索引）。具体按两层互补落地：在 `pg_bank_sharding` 内实现分表感知的运维子命令（`cli.py` / `[project.scripts]`），同时在容器 `/app/omh-bin/` 补齐薄包装 `hindsight-admin`（与 `hindsight-api` / `hindsight-worker` 并列）：兼容命令经 `omh-bootstrap` 透传原版，启用 `pg_bank_sharding` 时对 `run-db-migration` / `rename-bank` / `reembed` 路由到扩展处理，并对启用分表的 Schema 拦截 `backup` / `restore`，全程不改动 `upstream/hindsight/`。
   - **独立 `hindsight-worker` 启动顺序兜底**：`OmhLifecycleBridgeHttpExtension` 只挂在 HTTP API 进程中运行 `migration_hook`，独立的 `hindsight-worker` 进程不经过 HTTP lifespan。`router.py` 在查询 `_omh_pg_bank_sharding.bank_storage_routes` 时若遇表尚未建好（`UndefinedTableError`），应降级视作 `'shared'` 避免 Worker 启动崩溃；生产编排亦应确保先完成迁移/API 启动。
3. **存量共享表的配套调优**：
   - 建议同时配置 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS`，抑制留在共享表的长尾小 Bank 产生过量局部向量索引，并结合对象存储 `FileStorage`（S3/GCS/Azure）剥离大文件二进制。
4. **配置方式**：
   - 通过 `OMH_ENABLED_EXTENSIONS=pg_bank_sharding` 启用（占用互斥的 `memories` 扩展点）。
   - 规划环境变量：
     - `EXT_PG_BANK_SHARDING_MODE`：`none` | `all_new` | `allowlist`（仅作用于新建 Bank 的路由判定）
     - `EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST`：`allowlist` 模式下开启分流的租户 Schema 列表（逗号分隔）
     - `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS`：进程内 `(tenant_schema, bank_id)` 路由缓存 TTL 秒数（阶段一默认 `30.0`；`<= 0` 关闭跨请求缓存；阶段二 `#7072` 合入后默认设为 `0`）
     - `EXT_PG_BANK_SHARDING_DATABASE_URL` / `EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL`：可选的路由元信息库覆盖地址（默认回退至 Hindsight 主库连接）

## 9. `oh-my-hindsight` 工程目录与合规约束

### 9.1 目录结构
```text
extensions/pg-bank-sharding/
├── README.md / README.zh-CN.md
├── DEPLOYMENT.md / DEPLOYMENT.zh-CN.md
├── USAGE.md / USAGE.zh-CN.md
├── DESIGN.md / DESIGN.zh-CN.md
├── pyproject.toml
├── src/pg_bank_sharding/
│   ├── __init__.py          # 导出 MANIFEST 与 ShardedPostgresMemories
│   ├── manifest.py          # ExtensionPackageManifest(id="pg_bank_sharding", ...)
│   ├── router.py            # RouteStore、阶段一 LRU/TTL 缓存 -> 阶段二异步同连接直查、存量 Bank 兜底识别
│   ├── ddl.py               # LIKE 模板建表、组内外键补建、整表向量索引、删表
│   ├── upgrade.py           # synced_core_revision 检查、分表定向步骤、维度对齐与 pg_catalog 模板 Diff
│   ├── shard_steps.py       # 线性版本化 ShardStep 注册表与 VERIFIED_UPSTREAM_ALEMBIC_HEADS 审计基线
│   ├── cli.py               # 扩展运维 CLI（migrate、rename-bank、分表 reembed、repair-vector-indexes）
│   ├── retain_session.py    # 分表 RetainSession 适配层
│   ├── memories.py          # ShardedPostgresMemories(MemoriesExtension) 混合分发器
│   ├── _pg_sharded/         # 阶段一 PG SQL 适配层（上游 #7072 合入后可移除）
│   └── migrations/
│       └── versions/        # 仅创建 _omh_pg_bank_sharding.bank_storage_routes 的 Alembic 迁移
└── tests/
```

### 9.2 Manifest 与 CI 门禁要求
- **`pyproject.toml`**：在 `[tool.uv.sources]` 中以 editable 方式依赖 `hindsight-api-slim`（`../../upstream/hindsight/hindsight-api-slim`）与 `hindsight-ext-composite`，并注册 entry point（`docker/Dockerfile` 会自动安装 `extensions/*/` 下所有扩展包）：
  ```toml
  [project.entry-points."oh_my_hindsight.extensions"]
  pg_bank_sharding = "pg_bank_sharding:MANIFEST"
  ```
- **`ExtensionPackageManifest`**：声明 `id="pg_bank_sharding"`、`extensions={"memories": "pg_bank_sharding:ShardedPostgresMemories"}`、`migration_schema="_omh_pg_bank_sharding"`、`migration_hook="pg_bank_sharding.upgrade:run_migrations_and_sync"`、`has_ui=False`；**不要填写 `migration_versions` 或 `migration_script_location`**（`ExtensionPackageManifest` 中这两个字段与 `migration_hook` 互斥），改为在 `run_migrations_and_sync` 内显式将 `version_locations` 传给 `run_extension_migrations(...)`。
- **复用共享基础设施 `hindsight-ext-composite`**：`hindsight-ext-composite` 是所有扩展包共享的基础设施包（`scripts/check_extension_hygiene.py` 明确放行对 `hindsight_ext_composite` 的导入）。本扩展**不要**另写自定义 `env.py`、`alembic.ini` 或 Advisory Lock 封装，直接复用 `ExtensionPackageManifest`、`omh-bootstrap`、`OmhLifecycleBridgeHttpExtension` 与 `run_extension_migrations()`。
- **遵守 `scripts/check_extension_hygiene.py` 与 `scripts/check-extension-manifests.py` 门禁**：
  1. `ShardedPostgresMemories.alembic_version_locations()` **必须返回 `[]`**（路由表迁移统一交由 `OmhLifecycleBridgeHttpExtension` 使用独立版本表 `alembic_version_ext_pg_bank_sharding` 执行）。
  2. `migrations/versions/` 下每个迁移文件必须同时包含顶层同步函数 `upgrade()` 和 `downgrade()`，严禁 `execute('COMMIT')`，所有含 `CONCURRENTLY` 的 DDL 必须写在 `with op.get_context().autocommit_block():` 内。
  3. 任何扩展代码中的 SQL 均严禁出现指向内核表（`banks`、`documents`、`memory_units` 等）的 `REFERENCES`。
  4. 严禁跨 `extensions/*` 业务扩展包直接互相 `import`（仅允许引用共享基础设施 `hindsight_ext_composite`）。

## 10. 验收标准与测试矩阵

`extensions/pg-bank-sharding/tests/` 基于真实 PostgreSQL（`pg0-embedded` 或 `OMH_TEST_POSTGRES_URL`），结合上游内置的确定性 `mock` LLM（`memory_llm_provider="mock"`）与确定性 `FakeEmbeddings` / `FakeCrossEncoder`（slim CI 无需真实 API Key 或大模型下载），覆盖以下集成测试：
1. **存量保护**：扩展启用前已在共享表创建的 Bank，在 `EXT_PG_BANK_SHARDING_MODE=all_new` 下仍保持 `backend = 'shared'` 并正常读写共享表。
2. **分表创建与并发安全**：针对同一新建 `bank_id` 并发调用 `ensure_bank_storage`，能无报错建出 8 张 `<prefix>_*` 表、组内 `ON DELETE CASCADE` 外键与整表向量索引，且不建指向 `banks` 的外键、不在共享 `memory_units` 上残留空局部索引。
3. **端到端完整生命周期**：分表 Bank 完成 `begin_retain` / `RetainSession` → 4 路 `recall_unified`（语义 / BM25 / 图 / 时序）→ `count_consolidation_backlog` 与合并 → `index_pages` / `search_pages_semantic`（Mental Models / `reflect`）→ `apply_edit` 与 `delete_where` → 删文档（级联清 `chunks`/`memory_units`）→ 删单条记忆（级联清 `unit_entities`/`memory_links`）→ `bank_transfer`（含 `scan_memories` 返回 `entity_ids`）→ 删 Bank（`drop_bank_storage` 清空 8 张分表及路由记录）。
4. **非默认 Embedding 维度验证**：在 `store_owned = False` 与按 Bank 粒度的 `store_owned_for(bank_id)` 下配合非默认维度（如 `FakeEmbeddings(dimension=768)`）执行初始化与 `migration_hook`，验证空模板表 `memory_units` 与 `<prefix>_memory_units` 均对齐到 `vector(768)`，且 `mental_models` 向量索引不被误删。
5. **混排、多租户、双实例跨进程与 ASGI 生命周期**：同租户 Schema 内混排 `shared` 与 `sharded` Bank 时 `list_banks` 的 `fact_count` / `last_write_at` / `last_document_at` 准确；不同租户 Schema 下同名 `bank_id` 互不串表；通过两个独立 `ShardedPostgresMemories` / `Router` 实例模拟跨进程缓存刷新与 `UndefinedTableError` 降级，验证 `pg0://` 并发懒初始化连接池与 ASGI HTTP 生命周期迁移（`OmhLifecycleBridgeHttpExtension` / `migration_hook`）。
6. **滚动升级验证**：给模板表新增列/索引并推进 `alembic_version`，验证同步任务能自动更新 `<prefix>_*` 结构，且版本一致时直接跳过。
7. **仓库 CI 门禁全部通过**：
   - `extensions/pg-bank-sharding` 下的 `uv run pytest`
   - `python3 scripts/check-extension-manifests.py`
   - `python3 scripts/check_extension_hygiene.py`
   - `bash ci/audit-non-invasive.sh --cleanliness-only`

## 11. 预估工作量与上游演进收益

### 阶段一（不改 `upstream/hindsight/` 的当前方案）
- **SQL 适配副本（`_pg_sharded/`）**：从上游拷贝约 **13,049 行**（`postgres.py` + `pg/*.py`），实际手改约 200–300 行，用于将 `resolve_table` 接入 `postgres.py`、4 个直连 `pg/` 模块及 2 个 `DataAccessOps` 方法。
- **全新编写的功能代码（约 1,400 ~ 2,000 行）**：
  - `manifest.py` + `migrations/` + `router.py`：约 250–350 行
  - `ddl.py` + `upgrade.py`：约 350–500 行
  - `memories.py`（完整 `store_owned` 契约：懒连接池、`RetainSession` 与文档接口、`delete_where` / `apply_edit` / `scan_memories`、`index_pages` / `search_pages*`、聚合统计与 `count_consolidation_backlog`）：约 800–1,200 行
- **测试代码（约 800 ~ 1,200 行）**：覆盖单元测试与基于 `pg0-embedded` 的端到端集成测试。

### 上游 [#7072](https://github.com/vectorize-io/hindsight/issues/7072) 合入后的削减效果
- **合入异步表名解析器注入（`async table_resolver_for(..., *, conn=None)`）**：直接清零 **~13,049 行 `_pg_sharded/` 副本**及后续跟进上游升级的同步维护成本，并可直接在活跃 `conn` 上查路由（若分表 Bank 仍走 `store_owned_for == True`，`memories.py` 中的 `store_owned` 适配层（~800–1,200 行）仍需保留）。
- **若进一步将“共享表判断”与“非 SQL `store_owned`”解耦**：可同时省去 `RetainSession`、`index_pages` / `search_pages*`、`delete_where`、自持连接池代码以及跨进程 LRU/TTL 路由缓存，最终扩展功能代码收敛至 **约 500–800 行**（`router.py` + `ddl.py` + `upgrade.py` + `table_resolver_for`），测试代码收敛至 **约 400–600 行**。

