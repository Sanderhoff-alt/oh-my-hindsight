# Hindsight 扩展点与集成规范

[English](extension-points.md)

基线版本：Hindsight [`v1.3.0`](https://github.com/vectorize-io/hindsight/releases/tag/v1.3.0)（commit `937886199e0e3443f41f4d8180a16b12cc95c547`）。

## 1. 非侵入边界

- `upstream/hindsight/` 必须始终保持纯净（`git status --porcelain` 为空）。
- 后端扩展实现 Hindsight 官方 `Extension` 接口，以独立 Python 包形式交付。
- Hindsight 扩展机制并非动态插件市场，而是定义在 `hindsight_api.extensions.loader.EXTENSION_KINDS` 中的 8 个稳定接口，服务启动时通过环境变量绑定实现类。

## 2. 加载机制、配置与生命周期

所有扩展继承自 `hindsight_api.extensions.base.Extension`，加载格式统一为：

```bash
HINDSIGHT_API_<TYPE>_EXTENSION=mypackage.module:MyExtensionClass
```

- **配置自动收集**：所有匹配 `HINDSIGHT_API_<TYPE>_*`（排除 `*_EXTENSION`）的环境变量会被剥离前缀并转小写，作为 `config: dict[str, str]` 传入 `__init__(self, config)`。
- **生命周期与迁移**：
  - `async def on_startup(self) -> None` / `async def on_shutdown(self) -> None`。
  - 上游 `v1.3.0` 仅会在 HTTP API lifespan 中（`pg0` 启动后）直接调用 `TenantExtension` 与 `HttpExtension` 的 `on_startup()`/`on_shutdown()`，在 `MemoryEngine.initialize()`/`close()` 中（`pg0` 启动**前**）调用 `LLMRequestExtension` 与 `ModelCallExtension`；`OperationValidatorExtension` 与 `MemoryDefenseExtension` 在 API 进程中由 `OmhLifecycleBridgeHttpExtension` 负责桥接（独立 Worker 进程中应使用惰性初始化），而 `MCPExtension` 在上游既不会收到 `ExtensionContext` 也不会触发 `on_startup()`/`on_shutdown()`。
  - 基类虽提供 `@classmethod def alembic_version_locations(cls) -> list[str]`，但 `oh-my-hindsight` 可插拔扩展**严禁**将分支写入内核共享 `alembic_version`（日后下线扩展会触发 `migrations.py` 的 `ResolutionError` 并导致内核与其余扩展迁移全部被静默跳过）。扩展建表应在 `ExtensionPackageManifest` 上声明 `migration_versions` / `migration_script_location` / `migration_hook`，由 `OmhLifecycleBridgeHttpExtension` 在 `pg0`/DB 就绪后使用独立 `version_table` 统一执行（见[多扩展包自由组合与打包规范](extension-composition.zh-CN.md)）。
- **系统上下文（`ExtensionContext`）**：
  - `await self.context.run_migration(schema)`：创建并迁移指定 PostgreSQL Schema（含扩展自带的 Alembic 分支）。
  - `self.context.get_memory_engine()`：获取 `MemoryEngineInterface` 执行 retain/recall/reflect 等操作。

## 3. 官方 8 大扩展点契约与边界

### 3.1 `TenantExtension`（`HINDSIGHT_API_TENANT_EXTENSION`）

- **职责**：请求鉴权（`authenticate`、`authenticate_mcp`）、租户 Schema 选择（`TenantContext(schema_name=...)`）、租户发现（`list_tenants`）、租户级配置覆盖（`get_tenant_config`、`get_allowed_config_fields`）及 Bank 扩展表管理（`extra_bank_tables`、`provision_bank_tables`）。
- **内置 / 官方包**：`DefaultTenantExtension`、`ApiKeyTenantExtension`、`SupabaseTenantExtension`、`StaticKeysTenantExtension`。
- **适合放**：解析 `Authorization`、校验 JWT/API Key、映射用户/组织到 Schema、触发 `run_migration(schema)`。
- **不适合放**：细粒度 RBAC、配额扣减、计费、新增 HTTP/MCP 接口。

### 3.2 `OperationValidatorExtension`（`HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION`）

- **职责**：细粒度权限控制、限流、配额/余额校验、审计日志与参数增强，覆盖 30+ 操作钩子（`precheck`、`validate_retain`、`validate_recall`、`validate_reflect`、`validate_bank_read`、`validate_bank_write`、`on_*_complete`、`filter_bank_list`、`filter_mcp_tools`、`resolve_tag_scope`、`filter_retain_facts` 等）。
- **返回值**：`ValidationResult.accept()`、`ValidationResult.accept_with(...)`（可改写 `contents`、`tags`、`tags_match`、`tag_groups`）或 `ValidationResult.reject(reason, status_code=403)`。
- **不适合放**：JWT/Schema 解析（归 `TenantExtension`）、新增 HTTP/MCP 路由。

### 3.3 `HttpExtension`（`HINDSIGHT_API_HTTP_EXTENSION`）

- **职责**：通过 `get_router(memory: MemoryEngine) -> APIRouter` 向数据面挂载自定义 FastAPI 路由。
- **适合放**：计费/用量/审计查询接口、自定义管理 API、Webhook 接收端点。
- **不适合放**：拦截已有 `retain`/`recall`/`reflect` 权限（归 `OperationValidatorExtension`）、浏览器 Cookie 会话或前端页面。

### 3.4 `MCPExtension`（`HINDSIGHT_API_MCP_EXTENSION`）

- **职责**：通过 `register_tools(self, mcp: FastMCP, memory: MemoryEngine) -> None` 注册额外 FastMCP 工具。
- **不适合放**：过滤已有 MCP 工具的可见性（应使用 `OperationValidatorExtension.filter_mcp_tools()`）。

### 3.5 `MemoryDefenseExtension`（`HINDSIGHT_API_MEMORY_DEFENSE_EXTENSION`）

- **职责**：Retain 阶段内容安全筛查，通过 `screen(*, policy, bank_id, document_id, content, tags) -> DefenseDecision` 返回 `allow`、`redact` 或 `block`。
- **内置实现**：`MemoryDefenseRegexExtension`（基于正则筛查 `sensitive_data`）。
- **不适合放**：用户/组织鉴权、Bank 权限、用量计费。

### 3.6 `LLMRequestExtension`（`HINDSIGHT_API_LLM_REQUEST_EXTENSION`）

- **职责**：每次 LLM 调用前按 `LLMRequestTarget` 动态覆写模型、Provider、API Key 与请求头（返回 `LLMRequestOverrides` 或抛出 `LLMRequestRefused`）。
- **官方包**：`BankLLMRoutingExtension`（`hindsight-extensions/bank-llm-routing/`）。

### 3.7 `ModelCallExtension`（`HINDSIGHT_API_MODEL_CALL_EXTENSION`）

- **职责**：在每次模型调用（`record(call: ModelCall)`，要求非阻塞内存缓冲并在 `on_shutdown()` flush）及操作运行结束（`record_operation(run: OperationRun)`）时导出结构化遥测。

### 3.8 `MemoriesExtension`（`HINDSIGHT_API_MEMORIES_EXTENSION`）

- **职责**：替换核心记忆存储与多路检索引擎（默认 `PostgresMemories`）。提供 `initialize()`（引擎启动前自动升级全局 Schema/集合/索引）、`ensure_bank_storage(bank_id)`（按 Bank 幂等初始化）以及命名式 `start_store_migration` / `store_migration_status` 存量回填钩子。注：附件/大文件存储由独立的 `FileStorage` 抽象（PG / S3 / GCS / Azure）负责，不属于 `EXTENSION_KINDS`。

## 4. 选型速查决策树

```text
这个请求是谁、进哪个 Schema？         -> TenantExtension
能不能执行此操作 / 扣减配额？          -> OperationValidatorExtension
要新增数据面 REST 接口？              -> HttpExtension
要新增 MCP 工具？                     -> MCPExtension
要拦截或脱敏写入内容？                -> MemoryDefenseExtension
要按 Bank/操作动态路由模型与 Key？     -> LLMRequestExtension
要导出模型调用与操作耗时遥测？         -> ModelCallExtension
要替换记忆核心表与多路检索存储后端？   -> MemoriesExtension
```
