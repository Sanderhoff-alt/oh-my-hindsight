# Voice Memory（`voice_memory`）—— 部署与运维指南

> **适用对象**：部署、升级与维护启用了 `voice_memory` 扩展的 Hindsight 服务运维与平台工程师。
> **相关文档**：[用户与接入使用指南](USAGE.zh-CN.md) | [后端设计文档](DESIGN.zh-CN.md) | [English Deployment Guide](DEPLOYMENT.md)

`voice_memory` 在 `hindsight-api` / `hindsight-worker` 中注册 `qianfan_asr` 文件解析器，并在 `/ext/voice/v1/...` 下挂载只读 ASR 用量查询接口；底层由扩展专属 PostgreSQL 台账表（`_omh_voice_memory.asr_usage`）及 OpenTelemetry / Grafana 指标体系支撑。

---

## 1. 部署前置条件与架构影响

1. **启用扩展（`OMH_ENABLED_EXTENSIONS`）**：
   在**所有** API 与 Worker 容器中将 `voice_memory` 加入 `OMH_ENABLED_EXTENSIONS`（如 `OMH_ENABLED_EXTENSIONS=voice_memory` 或 `OMH_ENABLED_EXTENSIONS=pg_bank_sharding,voice_memory`）。
   - API 进程挂载 `VoiceMemoryHttpExtension`（`/ext/voice/v1/...`）并注册 `qianfan_asr`，使 `HINDSIGHT_API_FILE_PARSER` 与 `HINDSIGHT_API_FILE_PARSER_ALLOWLIST` 能识别该解析器名称。
   - Worker 进程在 Stage 1 `file_convert_retain` 异步任务期间执行实际音频检验与千帆 ASR 转写。
2. **千帆语音凭证与外网出站**：
   - 实际执行转写的进程必须配置 `EXT_VOICE_MEMORY_QIANFAN_API_KEY`（百度千帆 BCE v3 Bearer Token），并具备访问 `EXT_VOICE_MEMORY_QIANFAN_BASE_URL`（默认 `https://aip.baidubce.com`）的 HTTPS 出站网络能力。
   - 仅负责接收 `/files/retain` 请求和响应 `/ext/voice/v1/...` 查询的无状态 API 副本可不配置 API Key；但任何会运行 ASR 的节点（独立 `hindsight-worker`，或开启了 `HINDSIGHT_API_WORKER_ENABLED=true` 的单体 `hindsight-api`）**必须**提供该变量，否则任务会立即抛出 `RuntimeError` 失败。
3. **数据库状态（`_omh_voice_memory.asr_usage`）**：
   - 扩展通过 Alembic 自动创建并维护独立 schema `_omh_voice_memory` 与台账表 `asr_usage`：在 `hindsight-api` 启动阶段由 `OmhLifecycleBridgeHttpExtension` 执行 `run_manifest_migrations`，在 `omh-worker` 启动阶段由 `run_with_worker_hooks` 为含 `file_parsers` 的扩展自动执行（也可在独立发布步骤调用 `hindsight_ext_composite.migrations.run_extension_migrations(...)` 预执行）。
   - 默认与 Hindsight 主库共享 PostgreSQL（`HINDSIGHT_API_DATABASE_URL`）；若希望将计费台账压力隔离至独立数据库，可配置 `EXT_VOICE_MEMORY_DATABASE_URL`（以及可选的 `EXT_VOICE_MEMORY_MIGRATION_DATABASE_URL`）。
4. **Control Plane Web UI 影响**：
   - 扩展声明 `has_ui = False`：一期无需额外部署或修改 Control Plane 前端容器。只要后端配置好 `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown`，原生前端文件上传弹窗即可直接上传音频触发转写。

---

## 2. 配置与环境变量

### 扩展环境变量

| 变量名 | 默认值 | 所需节点 | 说明与运维注意事项 |
| --- | --- | --- | --- |
| `OMH_ENABLED_EXTENSIONS` | *(无)* | API + Worker | 必须包含 `voice_memory`（多个扩展以逗号分隔，如 `pg_bank_sharding,voice_memory`）。 |
| `EXT_VOICE_MEMORY_QIANFAN_API_KEY` | *(未设置)* | Worker（或内置 Worker 的 API） | 调用千帆极速语音识别接口的 `Bearer` 凭证。 |
| `EXT_VOICE_MEMORY_QIANFAN_BASE_URL` | `https://aip.baidubce.com` | Worker | 千帆接口基础地址（请求 `/rest/2.0/speech/publiccloudspeech/v1/asr/topspeed`），代理或沙箱环境可覆盖。 |
| `EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS` | `3600` | Worker | 单文件最长音频时长门禁（秒，`>= 1`）。超出时在本地直接报错，不消耗千帆配额。 |
| `EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS` | `600.0` | Worker | HTTP 读取超时（秒，`> 0`）；同时决定挂死任务判定截止时间：`deadline_at = started_at + 10s(connect) + 120s(write) + asr_timeout_seconds + 30s(grace)`。 |
| `EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS` | `90` | Worker / 台账 | `_omh_voice_memory.asr_usage` 自动清理保留天数（`>= 0`）。设为 `0` 可关闭自动清理以长期留存计费审计明细。 |
| `EXT_VOICE_MEMORY_DATABASE_URL` | *(未设置)* | API + Worker | 可选独立台账库连接串。设置后扩展读写与迁移均优先走该库，不再回退至 `HINDSIGHT_API_*` 库变量。 |
| `EXT_VOICE_MEMORY_MIGRATION_DATABASE_URL` | *(未设置)* | 迁移任务 | 仅在执行 `voice_memory` Alembic 迁移时生效的最高优先级连接串。 |
| `OMH_SKIP_MIGRATIONS` | `false` | API + Worker 多副本 | 若发布阶段已完成扩展迁移，可在业务副本启动时设为 `true` 跳过重复执行扩展 Alembic 检查。 |

### 推荐配套的 Hindsight 原生环境变量

| 变量名 | 推荐配置 | 原因与影响 |
| --- | --- | --- |
| `HINDSIGHT_API_FILE_PARSER` | `qianfan_asr,markitdown` | **Web UI 与混合文件上传必需**：`.wav`/`.mp3`/`.m4a` 优先由 `qianfan_asr` 转写，`.pdf`/`.txt`/`.docx` 自动回退 `markitdown`。 |
| `HINDSIGHT_API_FILE_PARSER_ALLOWLIST` | *(默认：全部已注册解析器)* | 可选白名单，限制调用方在 `/files/retain` 显式指定 `parser` 时的允许范围；使用语音识别须保留 `qianfan_asr`。 |
| `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB` | `100`（若需支持 60 分钟 WAV 可设为 `120`） | 原生批量上传大小限制（代码硬上限 500 MB）。Worker 内存需预留冗余以容纳单槽位的原始字节 + Base64 + JSON 请求体（约占文件体积的 2.5～3.5 倍）。 |
| `HINDSIGHT_API_FILE_DELETE_AFTER_RETAIN` | `true` | 当 Stage 1 音频转写失败时在 `FileStorage` 中暂存原始音频以支持 `retry` 重试；Stage 1 转写完成并派发 Stage 2 `retain` 后即刻删除原始文件（或随 Bank 删除一并清理）。 |
| `HINDSIGHT_API_METRICS_BACKLOG_ENABLED` | `true` | 开启后导出 `hindsight_async_operations` 指标，供 Grafana 面板观测 `file_convert_retain` 队列积压与状态分布。 |

---

## 3. 进程拓扑、资源评估与 Worker 启动入口

* **单机一体架构（`HINDSIGHT_API_WORKER_ENABLED=true`）**：
  `hindsight-api` 同时承载 HTTP 路由与后台队列，务必向其注入 `EXT_VOICE_MEMORY_QIANFAN_API_KEY` 与 `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown`。
* **API 与 Worker 分离部署（推荐生产环境）**：
  - 独立 Worker 必须使用 `/app/omh-bin/hindsight-worker` 作为启动命令（内部通过 `omh-bootstrap` 调用 `omh-worker`）。
  - 注意不要直接用上游裸 `hindsight-worker`：原生 Worker 不会自动装配 OMH 扩展解析器，唯有 `omh-worker` 会在启动工作循环前挂载 `voice_memory` 等插件的 `file_parsers`。
  - API 副本关闭内置 Worker（`HINDSIGHT_API_WORKER_ENABLED=false`），API 与 Worker 两侧保持一致的 `OMH_ENABLED_EXTENSIONS` 与 `HINDSIGHT_API_FILE_PARSER` 配置。
* **内存规划**：
  结合 `HINDSIGHT_API_WORKER_MAX_SLOTS` 评估峰值内存。若允许 100 MB～120 MB 单音频文件并发入库，除常规嵌入/LLM 内存外，建议为每个文件并发槽位额外预留 400～512 MiB 内存缓冲。

---

## 4. 数据库迁移、台账清理与可观测性

### 迁移与连接优先级

只要未设置 `OMH_SKIP_MIGRATIONS=true`，`_omh_voice_memory` 迁移会在以下两类进程启动时自动幂等执行：
- `hindsight-api`（经由 `OmhLifecycleBridgeHttpExtension` / `run_manifest_migrations`）；
- 通过 `/app/omh-bin/hindsight-worker` 运行的独立 Worker（`omh-worker` 会为声明了 `file_parsers` 的扩展执行 `run_manifest_migrations`）。

若多副本开启 `OMH_SKIP_MIGRATIONS=true`，请在上线前通过独立容器执行 `hindsight_ext_composite.migrations.run_extension_migrations(...)` 或先启动一轮不跳过迁移的 API/Worker 实例（注意：`hindsight-admin run-db-migration` 仅涵盖核心库与 `pg_bank_sharding` 迁移，不运行 `voice_memory` 迁移）。

`voice_memory` 数据库连接解析优先级如下：
1. `EXT_VOICE_MEMORY_MIGRATION_DATABASE_URL`（仅迁移阶段）
2. `EXT_VOICE_MEMORY_DATABASE_URL`
3. `HINDSIGHT_API_MIGRATION_DATABASE_URL`（仅迁移阶段；**注意一旦配置了 `EXT_VOICE_MEMORY_DATABASE_URL`，则不会回退使用此变量**）
4. `HINDSIGHT_API_DATABASE_URL`

### 台账保留策略（`asr_usage`）

* 当 `EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS > 0`（默认 `90` 天）时，`insert_in_progress`、`list_usage` 与 `get_usage_stats` 会触发受限流保护的异步清理任务：每 `300s` 检查一次（若单批删满 `1000` 行则每 `5s` 追赶一次），按 `started_at < now - usage_retention_days` 条件以 `SKIP LOCKED` 分批（每次最多 `1000` 行）物理清理过期记录。
* 删除 Memory Bank **不会**删除 `_omh_voice_memory.asr_usage` 中已有流水；记录以 `(tenant_schema, bank_internal_id)` 隔离，既防止同名重建 Bank 看到旧数据，也确保删除前的计费/审计 SQL 统计完整无缺。

### Prometheus 指标与 Grafana 看板

* API 与 Worker 的 `/metrics` 端点会导出以下 OTel 指标：
  - `voice_memory_asr_calls_total`（维度：`provider`、`model`、`format`、`outcome`、`tenant`）
  - `voice_memory_asr_duration_seconds_{bucket,count,sum}`（分桶范围 `0.5s` ～ `600s`）
  - `voice_memory_asr_audio_duration_seconds_total`
  - 配合开启 `HINDSIGHT_API_METRICS_BACKLOG_ENABLED=true` 后的 `hindsight_async_operations{operation_type="file_convert_retain"}`
* 仓库内置现成看板 [voice-memory.json](../../monitoring/grafana/dashboards/voice-memory.json)，导入 Grafana 并同时采集 API 与 Worker 端点即可查看 `file_convert_retain` 积压、ASR 成功率、P50/P95 延迟、超时/失败率以及每 5 分钟已转写音频时长。

---

## 5. 安全停用或卸载步骤

1. 从 `HINDSIGHT_API_FILE_PARSER` 中移除 `qianfan_asr`（例如恢复为仅 `markitdown`），若配置了 `HINDSIGHT_API_FILE_PARSER_ALLOWLIST` 也一并移除，随后在 API 与 Worker 中将 `voice_memory` 移出 `OMH_ENABLED_EXTENSIONS`。
2. 重启后，已显式指定 `parser="qianfan_asr"` 的新增或在途任务会快速报错失败；`/ext/voice/v1/...` 路由不再挂载。
3. 此前已成功转写并保留至 Hindsight 的文本记忆与文档数据不受影响。`_omh_voice_memory` schema 仍保留于数据库中供账单核对，可在确认不再需要历史台账后手动清理。
