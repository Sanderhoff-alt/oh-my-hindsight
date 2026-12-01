# `hindsight-ext-composite`

[English](README.md)

**oh-my-hindsight** 的后端组合扩展包装器、原子化扩展包启动器（`omh-bootstrap`）与独立 PostgreSQL Alembic 迁移辅助库。

## 核心能力

- **6 类可组合扩展包装器** (`hindsight_ext_composite.composites`)：
  - `CompositeHttpExtension`：顺序挂载 `/ext` 与根路由；若 `(method, path)` 冲突则快速抛出 `ValueError`。
  - `CompositeMCPExtension`：顺序注册 MCP 工具；若工具名冲突则快速抛出 `ValueError`。
  - `CompositeOperationValidator`：支持拒绝短路、`ValidationResult.accept_with(...)` 上下文传递、`on_*_complete` 广播及 `filter_*` / `resolve_*` / `*_scope` 管道组合。
  - `CompositeMemoryDefense`：`BLOCK` 短路、`REDACT` 内容串联脱敏。
  - `CompositeLLMRequestExtension`：按顺序合并 `llm`、`api_key` 与 `headers` 覆盖配置。
  - `CompositeModelCallExtension`：同步扇出 `record()` 与 `record_operation()`。
  - 所有组合包装器均透传 `set_context()`、`on_startup()` 与 `on_shutdown()`，且 `alembic_version_locations()` 固定返回 `[]`。
- **包清单与启动引导** (`omh-bootstrap`)：
  - 从 `oh_my_hindsight.extensions` entry points 发现 `ExtensionPackageManifest`（支持可选 `migration_versions`、`migration_script_location`、`migration_schema` 与 `migration_hook`）。
  - 加载 `.env`（`override=True`）并校验 `OMH_ENABLED_EXTENSIONS`（缺失包、`requires` 依赖、`required_envs`、`TenantExtension`/`MemoriesExtension` 互斥、`.env` 中混用 `HINDSIGHT_API_*_EXTENSION` 冲突检查）。
  - 自动展开为单目标直连或 `Composite*` + `HINDSIGHT_API_<TYPE>_TARGETS`，当激活包声明了迁移或使用 `operation_validator`/`memory_defense` 时自动注入 `OmhLifecycleBridgeHttpExtension`，并执行 `os.execvpe`。
- **后置 `pg0` 生命周期桥与独立迁移助手**（`OmhLifecycleBridgeHttpExtension`、`run_extension_migrations()`）：
  - 在 HTTP lifespan `on_startup()`（即 `MemoryEngine.initialize()` 与 `pg0` 启动之后）按依赖拓扑序统一执行各包声明的迁移，并将 `on_startup()`/`on_shutdown()` 桥接转发至 `OperationValidatorExtension` 与 `MemoryDefenseExtension`。
  - 优先读取 `EXT_<PKG>_MIGRATION_DATABASE_URL` / `EXT_<PKG>_DATABASE_URL`，未配置时回退至 `HINDSIGHT_API_MIGRATION_DATABASE_URL` / `HINDSIGHT_API_DATABASE_URL`。
  - 非 PostgreSQL 方言立即报错（快速失败）。
  - 通过 `asyncio.to_thread()` 运行 Alembic，使用独立版本表 `alembic_version_ext_<pkg>`，并通过双参数 PG 咨询锁 `(0x4F4D48, objid)` 协调多副本并发启动。

## 运行测试

```bash
cd extensions/hindsight-ext-composite
uv run pytest
```

若未设置 `OMH_TEST_POSTGRES_URL`，PostgreSQL 集成测试会自动使用内嵌 `pg0` 实例。
