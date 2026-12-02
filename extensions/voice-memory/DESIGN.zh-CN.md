# `voice-memory` 后端设计

[English](DESIGN.md)

状态为设计草案。适配基线为仓库锁定的 Hindsight `v1.3.0`（`937886199e0e3443f41f4d8180a16b12cc95c547`）。

## 1. 目标

客户上传一段录音，Hindsight 从中抽取记忆。Agent 结合对话生成文本查询，按需附带筛选条件，通过原生 `recall` 查询同一个 Memory Bank。一期用真实客户通话验证这条链路。 [原生 recall](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/recall.mdx)

整条上传链路采用**彻底全异步**：HTTP 入口只负责校验调用者权限与音频上传、流式将录音写入持久化临时存储（`FileStorage`）、持久化语音任务，并立即返回 `202 Accepted`。后台 Worker 负责运行 ASR、记录 ASR 用量、把转写正文交接给原生异步 `retain`，随后删除临时录音对象。

一期在 Worker 内接入百度智能云千帆音频文件转写极速版大模型（`topspeed`），直接复用 Hindsight 的 `FileStorage` 后端（`s3` / `gcs` / `azure` / `native` PostgreSQL），并提供按 Bank 查询的任务状态与 ASR 用量接口、OpenTelemetry 指标及 Grafana 看板。HTTP 接口跟着 `hindsight-api` 走，后台 ASR 消费跟着 Worker 角色走，无论单机一体还是分布式部署都天然兼容。

## 2. HTTP 契约

所有语音接口均解析 Bank alias，沿用 Hindsight 的 `Authorization` 契约，并将失败或尝试归属到已存在的 Memory Bank。新 Bank 通过原生接口创建。 [原生 Bank 创建方式](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/memory-banks.mdx)

### 语音写入（`POST`）

`POST /ext/voice/v1/banks/{bank_id}/retain` 接收 `multipart/form-data`，每次提交一个必填、非空的 `audio` 文件，拒绝未知字段和重复字段。由于全链路固定为异步，不再提供 `async` 表单参数；受理后一律返回 `202 Accepted`。

| 可选表单字段 | 含义 |
| --- | --- |
| `context` | 来源或场景，例如 `客户售后通话`，映射到原生 `items[0].context`。 |
| `timestamp` | 实际录音时间，使用带 `Z` 或明确 UTC 偏移的 ISO 8601 日期时间。入队前校验格式并映射到 `items[0].timestamp`。省略时由 Hindsight 默认使用写入时间。 |
| `document_id` | Bank 内唯一的稳定录音 ID，须为非空白字符串，例如 `call:8472`。映射到原生 `items[0].document_id`。省略时由 Hindsight 生成。 |
| `tags` | 一个 multipart 文本字段，内容为由非空白字符串组成的 JSON 数组，例如 `["account:42","channel:phone"]`。映射到原生 `items[0].tags`。省略或传 `[]` 时表示调用方未提供标签。 |

扩展在上传入口、落存储和创建任务之前即校验表单字段、调用者写权限和标签作用域。后台 ASR 完成后，转写正文写入原生 `items[0].content`。一段录音对应一个输入项，可以产生多条记忆。在同一个 Bank 复用 `document_id` 会替换该录音对应的文档及其记忆；需要保证更新顺序时，等前一个任务完成后再提交替换。每次被受理的重传都会创建一个新任务和一次新的 ASR 尝试。 [原生 retain 的字段语义](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/retain.mdx) · [原生写入权限检查](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L3890)

`202` 响应体（`application/json`）：

```json
{
  "job_id": "8c8b6e18-4f6c-4a62-8c7b-39e7c0a3d112",
  "bank_id": "canonical-bank-id",
  "status": "queued"
}
```

`202` 表示**录音已持久化暂存，且语音任务已提交到 PostgreSQL**。返回 `202` 后即便客户端断开连接，转写和记忆抽取也会继续在后台完成。

### 任务状态查询（`GET`）

`GET /ext/voice/v1/banks/{bank_id}/jobs/{job_id}` 让调用方通过单个 ID 追踪全链路进度。沿用与原生 `operations` 及 `llm-requests` 一致的租户鉴权、Bank 读权限和标签范围限制。 [原生任务接口](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/operations.mdx)

| `status` | 含义 |
| --- | --- |
| `queued` | 录音已写入 `FileStorage`，任务等待 Worker 领取。 |
| `transcribing` | Worker 已领取任务，正在调用 ASR 转写。 |
| `retaining` | ASR 返回有效文本并已交接给原生 `submit_async_retain`；响应包含 `retain_operation_id` 并实时聚合原生任务状态。 |
| `completed` | 原生 retain 任务已完成（Hindsight `async_operations` 中状态为 `completed`）。 |
| `failed` | 任务在 ASR 阶段失败（`no_usable_transcript`、`transcription_failed`、`transcription_timeout` 或租约过期后的 `unknown`），或原生 retain 失败；响应附带 `error` 及可空的 `asr_request_id` / `retain_operation_id`。 |

每次查询返回 `job_id`、规范化的 `bank_id`、`status`、`created_at`、可空的 `started_at` 与 `finished_at`、可空的 `asr_request_id`（对应 `asr-usage` 明细行）、可空的 `retain_operation_id`、可空的 `native_operation`（交接后原生任务的实时摘要），以及可空的 `error`（`{"code": "...", "message": "..."}`）。任务记录不含录音字节、转写正文或凭证。

### 千帆调用和文本提取

后台 Worker 在配置的千帆源地址调用 `POST /rest/2.0/speech/publiccloudspeech/v1/asr/topspeed`。使用部署的 API Key 做 Bearer 鉴权，传入 `model=qianfan-asr-v1`、`rate=16000`、`format`（由服务端根据文件头自动识别：`"wav"`、`"mp3"` 或 `"m4a"`）、扩展生成的 `cuid`（符合千帆长度限制），以及 `enable_detail=1`、`enable_subtitle=0`、`smooth_text=0` 和 `filter_sensitive=0`。 [千帆极速版接口](https://cloud.baidu.com/doc/qianfan-api/s/Tmwkh4e2e) · [API Key 鉴权](https://cloud.baidu.com/doc/AI_REFERENCE/s/Hm5us339w)

- **当 `FileStorage` 支持公网预签名 URL 时优先使用 `speech_url`**（`s3`、`gcs`、`azure` 或支持公开签名 URL 的自定义 `FileStorage` 扩展）。签发覆盖 ASR 超时加余量的短时效 GET 预签名 URL，满足千帆 2,048 字节 URL 长度限制，全程不在内存生成 Base64。
- **仅当 `FileStorage` 为 `native`（PostgreSQL）或 `EXT_VOICE_MEMORY_USE_PRESIGNED_URL=false`（内网私有存储、千帆公网不可达）时，回退为 Base64 `speech` 发送。**

模型字段以千帆请求参数表为准（官方 `curl` 示例仍沿用旧 `dev_pid`）。实现适配器前用真实千帆账号核验实际响应结构、`format` 支持、非 16kHz/双声道 `mp3`/`m4a` 的服务端兼容行为及预签名 URL 拉取兼容性。

1. HTTP 请求成功且 `error_code == 0` 时，优先使用 `result[0]` 中的完整转写。
2. 全文缺失或为空时，从 `detailed_result` 的可用分句逐条读取 `res[0]`。所有有效分句都有 `begin_time` 时按其稳定排序，否则沿用返回顺序。保留标点，用换行拼接，只向原生 `submit_async_retain` 交付一份正文。
3. 调用成功但无可用全文或分句时，记为 `no_usable_transcript`。HTTP 失败、业务错误或字段类型异常记为 `transcription_failed`。ASR 客户端请求超时记为 `transcription_timeout`。

### 错误

HTTP 上传/查询错误使用 `{"detail":{"code":"…","message":"…"}}`，并保留原生鉴权、预检、Bank 类型和写权限拒绝的状态码及 `Retry-After` 等相关响应头。

| 条件 | 阶段 / HTTP | 扩展错误码 |
| --- | --- | --- |
| multipart 请求无法解析 | 上传（`400`） | `invalid_multipart` |
| 请求体或录音格式不支持 | 上传（`415`） | `unsupported_media_type` |
| 录音超过 `EXT_VOICE_MEMORY_MAX_AUDIO_BYTES`（默认 500 MB）或 `native` Base64 回退上限 | 上传（`413`） | `audio_too_large` |
| 缺少音频、空文件或截断文件、未知或重复字段、表单字段值非法 | 上传（`422`） | `invalid_voice_request` |
| 录音时长超过 `EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS`（默认 3600 秒） | 上传（`422`） | `audio_too_long` |
| 上传流分块读取空闲超时 | 上传（`408`） | `upload_timeout` |
| 当前 API 进程的上传并发名额已满（`EXT_VOICE_MEMORY_MAX_UPLOAD_IN_FLIGHT`） | 上传（`503`） | `voice_busy` |
| 入队或查询时用量/任务库不可用 | 上传 / 查询（`503`） | `voice_storage_unavailable` |
| 暂存时 `FileStorage` 不可用 | 上传（`503`） | `voice_staging_unavailable` |
| 无有效转写，例如纯静音 | 任务（`failed`） | `no_usable_transcript` |
| ASR 调用失败或返回无法解析的结果 | 任务（`failed`） | `transcription_failed` |
| Worker 调用 ASR 超过 `EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS` | 任务（`failed`） | `transcription_timeout` |
| 提交 ASR 后 Worker 崩溃或租约过期 | 任务（`failed`） | `transcription_outcome_unknown` |
| 下游原生 `submit_async_retain` 或执行失败 | 任务（`failed`） | `retain_failed` |

### ASR 用量接口

两个接口均返回 JSON，解析 Bank alias，并沿用原生 `llm-requests` 的租户鉴权、Bank 读权限和标签范围约束。Bank 不存在返回 `404`，仅具备部分标签权限的调用方查询整 Bank 时返回 `403`。响应返回规范化 `bank_id` 和生效的 `retention_days`。原生 LLM 用量仍通过 Hindsight 的 `llm-requests` 和 `llm-requests/stats` 查询。 [原生用量鉴权](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L14787)

| 路由 | 返回内容 |
| --- | --- |
| `GET /ext/voice/v1/banks/{bank_id}/asr-usage` | 每次转写尝试一条记录，按 `started_at` 和 `id` 倒序排列。支持按 `id`（或 `job_id`）查询保留期内的单次尝试。使用 `limit`（默认 `50`，最大 `500`）和 `next_cursor` 分页读取 `items`。 |
| `GET /ext/voice/v1/banks/{bank_id}/asr-usage/stats` | 返回窗口总计 `totals` 和按 UTC 自然日划分的 `buckets`（含保留期内无记录日期）：`attempts`、`status_counts`、`input_audio_ms`、`provider_audio_ms` 和 `provider_duration_count`。无回报时长时 `provider_audio_ms` 为 `null`。 |

两个接口均支持按 `provider`、`model` 和 `status` 筛选，支持带明确偏移量的 ISO 8601 `start_date`（含边界）与 `end_date`（不含边界，默认最近 7 天，最长 31 天），按 `started_at` 过滤分桶。每条明细包含 `id`、`job_id`、`provider`、`model`、`status`、`started_at`、可空 `finished_at` 和 `asr_latency_ms`、`input_audio_ms`、可空 `provider_audio_ms`，以及可空 `provider_request_id`（`corpus_no`）和 `error_code`。用量记录只存运行元数据，不含录音、转写文本、prompt、文件名、URL 或凭证。

## 3. 扩展集成与部署拓扑

`voice-memory` 将 **API 接入/查询** 与 **后台 ASR 执行** 职责分离，从而在**不引入第三个独立服务**的前提下，同时无缝兼容单机一体部署（`HINDSIGHT_API_WORKER_ENABLED=true`）和分布式 API + 独立 `hindsight-worker` 部署（`HINDSIGHT_API_WORKER_ENABLED=false`）。

```mermaid
flowchart LR
    Client["客户端与调用凭证"] -->|1. 上传录音| API["hindsight-api (HttpExtension)"]
    API -->|鉴权、预检与标签/写权限校验| Validator["Tenant & OperationValidator"]
    API -->|2. 流式暂存录音| Store[("Hindsight FileStorage (S3 / PG)")]
    API -->|3. 插入 queued 任务并返回 202 job_id| DB[("共享 PostgreSQL")]
    Client -->|查询任务进度 / ASR 用量| API
    Worker["Worker 运行时（单机为 API，分布式为 hindsight-worker）"] -->|4. SKIP LOCKED 抢占任务| DB
    Worker -->|5a. 出预签名 speech_url 或读取字节| Store
    Worker -->|5b. 转写并记录 asr-usage| ASR["千帆 topspeed"]
    Worker -->|6. submit_async_retain 并清理临时录音| DB
    Poller["原生 WorkerPoller"] -->|7. 抽取事实并写入记忆| DB
```

### API 与 Worker 分工（`hindsight-ext-composite` Worker 生命周期桥）

1. **API 职责（`HttpExtension`）**：注册一个 `HttpExtension`（`id="voice_memory"`，`has_ui=False`），路由前缀 `/ext/voice/v1/banks/{bank_id}`。仅在 `hindsight-api` 中运行，负责 `POST /retain`、`GET /jobs/{job_id}`、`GET /asr-usage` 与 `GET /asr-usage/stats`。
2. **Worker 职责（通过 `hindsight-ext-composite` 挂载 `worker_runner`）**：上游 `hindsight-worker`（`hindsight_api/worker/main.py`）会加载 `TenantExtension`、`OperationValidatorExtension` 和 `MemoryEngine`，但不加载 `HttpExtension`。为了在不修改 `upstream/hindsight/` 的前提下让扩展后台任务自然跟着 Worker 角色走：
   - 在 `hindsight-ext-composite` 的 `ExtensionPackageManifest` 增加可选的 `worker_runner` 入口声明（接收活跃 `MemoryEngine` 与停机信号的异步生命周期 runner）。
   - 当 `HINDSIGHT_API_WORKER_ENABLED=true`（单机一体）时，由 API 侧的 `OmhLifecycleBridgeHttpExtension` 随 API 启停并排空 `worker_runner`；
   - 当部署独立 `hindsight-worker`（通过 `docker/omh-bin/hindsight-worker` 经 `omh-bootstrap` 启动）时，由 Worker 启动器在 `hindsight-worker` 进程内随 `MemoryEngine` 和 `WorkerPoller` 一起挂载和优雅排空 `worker_runner`（此时 `HINDSIGHT_API_WORKER_ENABLED=false` 的 API 副本不会运行它）。 [扩展包注册规范](../../docs/extension-composition.zh-CN.md)

### 安全校验、权限定界与原生 `retain` 交接

- **绝不在 PostgreSQL 持久化调用者 Token 或 API Key。** JWT/Bearer Token 在后台转写期间可能过期，且不应落盘留存。
- **对齐原生 `files/retain`：在上传入口做完权限与标签定界。** 在 `POST /retain` 中拿着调用者真实的 `RequestContext`，完成租户解析、`RETAIN` 预检、确认 Bank 存在，并执行原生写入与标签范围校验（等价于 `MemoryEngine._check_retain_writes`），全部通过后再写 `FileStorage` 和入队。 [原生文件上传前置校验](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L24495)
- **后台通过 `MemoryEngine.submit_async_retain` 交接文本**：
  - 在 Worker 内，将 `_current_schema` 切到任务记录的 `tenant_schema`，构造 `RequestContext(internal=True, user_initiated=True, tenant_id=job.tenant_id, api_key_id=job.api_key_id)` 直接调用当前 Worker `MemoryEngine` 的 `submit_async_retain(...)`。
  - 当 `internal=True` 时，原生 `submit_async_retain` 会跳过 `TenantExtension.authenticate` 和 `_tag_scope`（因此依赖上传入口已完成范围检查），但依然会触发 `OperationValidator.validate_retain` 做配额/信用点/Bank 访问校验；而且即使在 `hindsight-worker`（使用 `WorkerTaskBackend`）中调用，它也会在同一事务里把文本任务原子写入 `async_operations`，下一轮循环即由原生 `WorkerPoller` 领走抽记忆。 [原生 `internal` 鉴权与标签定界](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L4108) · [原生事务入队](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L24169) · [`WorkerTaskBackend`](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/task_backend.py#L126)

### 存储复用、PostgreSQL 表结构与 ASR 用量记录

- **零入侵复用原生 `FileStorage`。** 直接复用 `memory._file_storage`（或通过 `hindsight_api.engine.storage.create_file_storage` 构建）。临时录音 key 遵循 `f"{bank_storage_prefix(bank_id, schema=tenant_schema)}voice/{job_id}.{ext}"`：天然继承租户与 Bank 隔离，且在原生 `delete_bank` 删除 Bank 时会随 `bank_storage_prefix(bank_id)` 自动清扫，而在仅清空记忆时不会误删在途语音任务文件。 [原生 `FileStorage`](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/storage/__init__.py#L43) · [原生删库前缀清理](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L12805)
- **仅作持久化临时中转，用完即删。** 当 `submit_async_retain` 确认入队（或任务终态 `failed`）后立即删除 `storage_key`；同时在对象存储桶配置生命周期过期规则（如 1~7 天）并由 Worker 定期清扫孤儿文件，作为崩溃兜底。
- **在扩展独立 Schema 中建两张表**（沿用 `ExtensionPackageManifest` 独立 Alembic 迁移，并用 `banks.internal_id` 隔离同名重建 Bank 的历史数据）：
  1. `voice_jobs`：记录 `job_id`（主键）、`tenant_schema`、`bank_id`、`bank_internal_id`、`tenant_id`、`api_key_id`、`status`、`storage_key`、`audio_format`、`input_audio_ms`、`input_audio_bytes`、`context`、`recorded_at`、`document_id`、`tags`、`lease_owner`、`lease_expires_at`、`asr_request_id`、`retain_operation_id`、`error_code`、`error_message` 及时间戳。索引 `(status, lease_expires_at, created_at)` 支撑 `FOR UPDATE SKIP LOCKED` 抢占，索引 `(tenant_schema, bank_id, bank_internal_id, created_at)` 支撑查询。
  2. `asr_usage`：每次向 ASR 供应商提交记一行（`id`、`job_id`、`tenant_schema`、`bank_id`、`bank_internal_id`、`provider`、`model`、`status`、`started_at`、`finished_at`、`deadline_at`、`asr_latency_ms`、`input_audio_ms`、`provider_audio_ms`、`provider_request_id`、`error_code`），按 `(tenant_schema, bank_id, bank_internal_id, started_at, id)` 建索引，90 天保留期分批清理。
- **禁止静默重复提交 ASR 扣费。** 调千帆 `topspeed` 前先提交带 `deadline_at` 的 `in_progress` 用量行。由于 `topspeed` 没有可断点续查的 `task_id`，若 Worker 在提交后崩溃或租约过期，清扫任务在越过 `deadline_at` 后将该次尝试标为 `unknown`、将任务置为 `failed`（`transcription_outcome_unknown`），绝不自动重发计费请求。
- **OpenTelemetry 指标与 Grafana 看板。** 通过 Hindsight 已初始化的 OpenTelemetry meter provider 注册 `voice_memory` 指标（`HttpExtension` 在 API `/metrics` 暴露上传与查询指标；`worker_runner` 在 Worker `/metrics` 暴露 ASR 与任务指标）。一期交付 `monitoring/grafana/dashboards/voice-memory.json`。 [Meter provider 初始化](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/metrics.py#L208) · [Worker 指标端点](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/worker/main.py#L149)

### 环境变量

在 API 与 Worker 部署的 `OMH_ENABLED_EXTENSIONS` 中均启用 `voice_memory`。`EXT_VOICE_MEMORY_QIANFAN_API_KEY` 在 Worker runner 初始化时校验（不写入 Manifest 全局 `required_envs`，这样分离部署下的无状态 API 副本无需持有 ASR 密钥）。

| 变量 | 默认值或要求 | 作用域与含义 |
| --- | --- | --- |
| `EXT_VOICE_MEMORY_QIANFAN_API_KEY` | Worker 运行时必填 | 千帆适配器的 API Key。 |
| `EXT_VOICE_MEMORY_QIANFAN_BASE_URL` | `https://aip.baidubce.com` | 千帆 HTTPS 源地址，接入可信反向代理时可覆盖。 |
| `EXT_VOICE_MEMORY_USE_PRESIGNED_URL` | `auto`（S3/GCS/Azure 为 `true`，`native` 为 `false`） | `FileStorage` 支持公网预签名 URL 时传 `speech_url`；`false` 强制拉字节走 Base64 `speech`。 |
| `EXT_VOICE_MEMORY_PRESIGNED_URL_TTL_SECONDS` | `600` | 传给 `get_download_url()` 的预签名 URL 有效期（覆盖 ASR 超时加余量）。 |
| `EXT_VOICE_MEMORY_MAX_AUDIO_BYTES` | `524288000`（500 MB） | 对齐千帆公开的 500 MB 单文件上限。 |
| `EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS` | `3600`（1 小时） | 对齐千帆公开的 1 小时单文件时长上限。 |
| `EXT_VOICE_MEMORY_BASE64_MAX_BYTES` | `33554432`（32 MiB） | 回退到 Base64 `speech` 路径（`native` PG 或 `USE_PRESIGNED_URL=false`）时的安全体积上限，防止 Worker OOM。 |
| `EXT_VOICE_MEMORY_UPLOAD_IDLE_TIMEOUT_SECONDS` | `30` | API 入口流式接收上传分块的最大空闲间隔。 |
| `EXT_VOICE_MEMORY_MAX_UPLOAD_IN_FLIGHT` | `16` | 单个 API 进程同时接收上传流的最大并发数。 |
| `EXT_VOICE_MEMORY_WORKER_CONCURRENCY` | `4` | 单个 Worker 进程并发执行的 ASR 任务上限。 |
| `EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS` | `300` | 调用 `topspeed` 接口的请求超时（配 `10s` 连接超时）；按最长录音 PoC 实测校准。 |
| `EXT_VOICE_MEMORY_JOB_LEASE_SECONDS` | `360` | Worker 任务租约时长（须大于 `ASR_TIMEOUT_SECONDS` 加交接余量）。 |
| `EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS` | `90` | `asr_usage` 及终态 `voice_jobs` 元数据的保留天数。 |
| `EXT_VOICE_MEMORY_DATABASE_URL` | Hindsight 解析后的 PostgreSQL 主库地址 | 可选的扩展表专用库地址（API 与 Worker 须一致）。 |
| `EXT_VOICE_MEMORY_MIGRATION_DATABASE_URL` | 沿用仓库迁移地址优先级 | 可选的迁移凭证。 |

> [!NOTE]
> 生产环境跑满 500 MB / 1 小时上限需配置公网可达的对象存储 `FileStorage`（`s3` / `gcs` / `azure` / BOS），让上传流式直写存储且千帆通过 `speech_url` 拉取。若仅使用默认的 `native` PostgreSQL `FileStorage`，Worker 内存中的 Base64 膨胀受 `EXT_VOICE_MEMORY_BASE64_MAX_BYTES` 保护。

## 4. 音频校验与临时暂存

- **支持的音频格式（`wav`、`mp3`、`m4a`）**：接收 **WAV**（PCM）、**MP3** 和 **M4A**（AAC）纯音频文件，由服务端从文件头自动嗅探格式，不向调用方暴露 `format`、`rate` 或 `channel` 表单字段。显式拒绝视频容器（`mp4`、`mov`）、无头裸 `pcm` 与老式 `amr`（返回 `415 unsupported_media_type`）。
- **零 FFmpeg 校验与时长检查**：流式将上传写入请求级临时文件（或 `SpooledTemporaryFile`），边接收边统计实际字节数（覆盖无 `Content-Length` 请求）并校验 `EXT_VOICE_MEMORY_MAX_AUDIO_BYTES`（若 `USE_PRESIGNED_URL` 解析为 `false` 则同时校验 `EXT_VOICE_MEMORY_BASE64_MAX_BYTES`），通过后再调用 `FileStorage.store_stream(...)`。其中 PCM WAV 用 Python 标准库 `wave` 检查（`16 kHz`、单声道、`16-bit` 及帧完整性），`mp3` / `m4a` 使用纯 Python、MIT 协议、零二进制依赖的 `tinytag` 读取头部、时长（`<= EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS`）、采样率与声道数，不向镜像引入 `ffmpeg`。 [Python `wave`](https://docs.python.org/3.11/library/wave.html)
- **采样率与声道策略（PoC 实测门禁）**：千帆 `topspeed` 接口 `rate` 固定传 `16000`。实现前在 PoC 中实测：当 `rate=16000` 时，千帆服务端是否支持并自动重采样 44.1/48 kHz 或双声道的 `mp3` / `m4a`。若千帆严格拒收，则在入口校验直接拦截非 16 kHz / 多声道音频（`422`），一期不引入服务端 `ffmpeg` 转码。
- **本地上传临时文件**：严格限定在单次请求作用域内（`TMPDIR` 下由 `tempfile` 独占生成，绝不采用客户端文件名），在返回 `202` 或错误前即关闭并删除。 [Python `tempfile`](https://docs.python.org/3.11/library/tempfile.html#tempfile.mkstemp)

## 5. 演进边界

| 触发条件 | 后续变更 |
| --- | --- |
| 超长录音触及千帆 `topspeed` 服务端 HTTP 超时，或需要支持崩溃后断点续查 ASR | 在 `ASRProvider` 内新增 `qianfan:file_task`（`llm/voice/create` + `llm/voice/query`），把 `provider_task_id` 写入 `voice_jobs`，重启后的 Worker 直接续查 `query` 不重复扣费。HTTP 契约、`FileStorage` 与 `voice_jobs` 结构均无需改动。 [千帆提交任务](https://cloud.baidu.com/doc/qianfan-api/s/Bmwkckst9) · [千帆查询结果](https://cloud.baidu.com/doc/qianfan-api/s/cmwkdlwl4) |
| 客户使用百度 BOS 且原生 `obstore` S3 预签名存在签名兼容性问题 | 通过上游已支持的 `HINDSIGHT_API_FILE_STORAGE_EXTENSION` 挂接 BOS `FileStorage` 后端，或在扩展内包一层 BOS 存储适配器，无需修改上游核心代码。 |
| 客户需要为非 16 kHz/双声道录音做服务端转码，或支持 OGG / 从 MP4/MOV 抽取音轨 | 在 Worker 侧增加显式转码/抽轨步骤（如 `ffmpeg`）或扩展解析器，同时保持现有异步任务契约不变。 |
| 接入其他云厂商或自托管 ASR | 实现同一 `ASRProvider` 接口（接收 `FileStorage`、`storage_key` 与超时预算）并增加配置选择器。 |
| 调用方只有音频且需要直接查询 Memory Bank | 评估独立的短语音 `recall` / `reflect` 入口，返回实际用于检索的文本并开放原生筛选条件。 |
| 客户需要回听或重新处理录音 | 在交接 `retain` 后保留 `storage_key` 而非立即删除，关联到 `document_id`，补齐保留期、权限控制和带鉴权的回听接口。 |
| 客户需要统一的模型用量报表 | 按租户、Bank 和时间窗把 `asr-usage` 与原生 `llm-requests` / `ModelCallExtension` 数据按各自单位汇总展示。 |

## 6. 设计核查与验收

| 原则 | 核查结果 |
| --- | --- |
| 第一性原理 | 录音入库本质上就是像 `/files/retain` 一样的异步 ETL 管道：上传做权限定界与持久化暂存后立刻返回 `202`，后台完成 ASR 与原生入队，完成后清理临时文件；Agent 通过原生文本 `recall` 带上下文精准查询。 |
| 奥卡姆剃刀 | 复用原生 `FileStorage`、`MemoryEngine.submit_async_retain` 和通过 `hindsight-ext-composite` 挂载到 `hindsight-worker` 的能力；一期只实现 `topspeed`；只接主流纯音频（`wav`/`mp3`/`m4a`）并用纯 Python（`wave` + `tinytag`）免 `ffmpeg` 校验；不造语音 `recall`，也不造第三个独立 `voice-memory-worker` 服务。 |
| 面向未来 | `ASRProvider`、`FileStorage` 和 `worker_runner` 把上游/供应商协议（`file_task`、Whisper）、存储后端和部署拓扑隔离在稳定边界之后。 |

实现前用真实千帆 Key 和代表性客户录音（含 `wav`、`mp3`、`m4a`、经目标对象存储签发 `speech_url` 的 15~60 分钟长录音，以及 `rate=16000` 下 44.1/48 kHz 双声道 `mp3`/`m4a` 样本）跑一次 PoC，确认 `topspeed` 长连接稳定性、P95/P99 耗时、重采样兼容行为以及预签名 URL 公网拉取成功率。

实现后验收覆盖以下行为：

- 上传带改口和相对日期的历史通话录音（`wav`、`mp3`、`m4a`）及 `context`、`timestamp`、`document_id`、`tags`；拿到 `202` + `job_id` 后立刻断连，通过 `GET /jobs/{job_id}` 追踪 `queued -> transcribing -> retaining -> completed`，并用原生文本 `recall` 验证记忆。
- 验证暂存前的服务端格式嗅探与校验：拒绝视频容器（`mp4`、`mov`）、无头 `pcm`、`amr`、截断的 WAV/MP3/M4A 文件、无 `Content-Length` 且超过 500 MB 的上传，以及超过 3600 秒的录音。
- 验证上传入口鉴权、`precheck`、Bank alias 解析、写入与标签作用域校验（越权写入在写 `FileStorage` 和入队前被拦截），以及后台不持久化调用者 Bearer Token 完成 `submit_async_retain` 交接。
- 验证两种部署拓扑（`HINDSIGHT_API_WORKER_ENABLED=true` 单机一体 API，以及 `HINDSIGHT_API_WORKER_ENABLED=false` 无千帆密钥的 API 副本 + 通过 `omh-bootstrap` 运行 `worker_runner` 的独立 `hindsight-worker`）。
- 验证在 `s3`（`store_stream` + `speech_url` 支持到 500 MB / 1 小时）与 `native` PG（4 MiB 分块写入 + Base64 回退 + `BASE64_MAX_BYTES` 拦截）两种存储下均可工作，交接/失败后自动清理 `storage_key`，且原生 `delete_bank` 自动清扫残留前缀。
- 验证 Worker 租约过期 / 崩溃恢复时将超时 `in_progress` 尝试标为 `unknown` 并将任务置为 `failed`（`transcription_outcome_unknown`），绝不静默重复提交 ASR 扣费。
- 验证 `asr-usage` 与 `/stats` 筛选、保留期、同名重建 Bank 的 `bank_internal_id` 隔离、API 与 Worker 两侧 `/metrics` 指标，以及 Grafana 看板。

## 7. 核心参考

### 百度智能云千帆

- [音频文件转写极速版大模型](https://cloud.baidu.com/doc/qianfan-api/s/Tmwkh4e2e)
- [百度智能云 API Key 鉴权](https://cloud.baidu.com/doc/AI_REFERENCE/s/Hm5us339w)

### Hindsight v1.3.0 与 oh-my-hindsight

- [原生 `FileStorage` 存储后端（`storage/`）](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/storage/__init__.py)
- [原生 `/files/retain` 前置校验与异步交接](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L24463)
- [原生 `submit_async_retain` 与 `internal` 上下文](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L24169)
- [原生 `hindsight-worker` 入口](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/worker/main.py#L342)
- [原生 retain](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/retain.mdx) · [原生 recall](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/recall.mdx) · [异步任务接口](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/operations.mdx)
- [oh-my-hindsight 扩展包注册规范](../../docs/extension-composition.zh-CN.md)
