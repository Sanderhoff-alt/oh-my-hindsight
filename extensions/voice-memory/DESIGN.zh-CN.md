# `voice-memory` 后端设计

[English](DESIGN.md)

基于仓库锁定 Hindsight `v1.3.0` 基线（`937886199e0e3443f41f4d8180a16b12cc95c547`）的架构与设计定稿：直接长在 Hindsight 原生 `FileParser` + `/files/retain` 管道之上。

## 1. 目标

客户将录音写入 Hindsight Memory Bank，Agent 通过原生文本 `recall` 结合上下文和筛选条件检索抽取出的记忆。 [原生 recall](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/recall.mdx)

本方案不再重复造上传接口、任务表、Worker 抢锁调度器和任务查询接口，而是将百度智能云千帆极速版（`topspeed`）实现为一个与 `markitdown` / `iris` / `llama_parse` 平级的**原生 `FileParser`（`qianfan_asr`）**：

- **上传、鉴权、包体大小限制、排队、调度、重试、临时文件清理、进展查询、取消与回调**全部直接复用原生 `POST /v1/default/banks/{bank_id}/files/retain`、`FileStorage`、`async_operations`、`WorkerPoller`、`/operations` 与 `retain.completed` Webhook。
- **音频校验直接内聚在 `QianfanASRParser.convert()` 中**且在调千帆前执行：坏 WAV、超 1 小时或超 500 MB 录音、不支持格式（`mp4`/`mov`/`pcm`/`amr`）当场快速失败（`0` 次重试），不消耗千帆额度。
- **ASR 专属可观测性**（90 天保留期的 `asr-usage` 明细与统计接口、OTel `/metrics` 指标、独立 Grafana 看板）是唯一净新增的业务表面。

## 2. HTTP 契约与原生流转

所有写入、Bank 管理与进展查询全部沿用 Hindsight 原生接口（`Authorization`、租户鉴权、Bank alias 与 Bank 权限）。扩展 HTTP 路由仅保留只读的 ASR 用量查询接口。 [原生文件接口](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/api/http.py#L10057-L10217)

### 写入入口

语音写入直接复用原生 **`POST /v1/default/banks/{bank_id}/files/retain`**（默认开启 `HINDSIGHT_API_ENABLE_FILE_UPLOAD_API=true`），官方 SDK 与 Control Plane UI 零改造直接兼容：

- 调用方在 `FileRetainRequest` 中指定 `parser="qianfan_asr"`（请求级或 `files_metadata` 文件级），或服务端配置默认解析链 `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown`。
- 原生 `/files/retain` 在写 `FileStorage` 和入队前已同步校验租户与 Bank 权限、`FILES_RETAIN` 预检、标签写入权限、解析器白名单、文件数量（`HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE`）以及总批次体积（`HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB`，默认 `100` MB，超限直接同步返回 HTTP `400`）。
- 全部原生 `FileRetainMetadata` 字段（`context`、`timestamp`、`document_id`、`tags`、`metadata`、`strategy`）及批量上传能力原样继承，扩展不写任何转发包装层。

> [!NOTE]
> 由于 `FileParser.convert(file_data: bytes, filename: str)` 在 Worker 内存里接收整段 `bytes`，`voice-memory` 直接复用原生的 `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB`（默认 `100` MB）作为 HTTP 上传门禁；若部署为其他文档调高该值，`QianfanASRParser.convert()` 内部仍按千帆 500 MB 协议硬上限拦截。在默认 100 MB 下，Base64 `speech` 约展开为 133 MB JSON（足够覆盖 1 小时 `mp3`/`m4a` 的 15~30 MB 以及约 54 分钟 16 kHz 单声道 16 位 PCM WAV；若需接收完整 1 小时约 110 MiB 的 WAV，只需将原生 `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB` 设为 `120`，并按 `HINDSIGHT_API_WORKER_MAX_SLOTS` 预留 Worker 内存）。

### 进展观察与两阶段原生生命周期

入队后，调用方完全使用原生 `/operations` 和 `/webhooks` 接口观察与控制任务，无需任何扩展自定义任务接口：

1. **第一阶段（`file_convert_retain`）**：`POST .../files/retain` 返回的就是该阶段的 `operation_id`。Worker 执行 `QianfanASRParser` -> 写入 `asr_usage` -> 在同一事务内插入第二阶段 `retain` 任务并把第一阶段标为 `completed`，随后按 `HINDSIGHT_API_FILE_DELETE_AFTER_RETAIN=true`（原生默认）自动删除音频字节。
2. **第二阶段（`retain`）**：`WorkerPoller` 领取新生成的文本任务完成 LLM 事实抽取与向量入库。

调用方确认记忆入库或观察异常的方式：
- **成功推送（`retain.completed`）**：为 Bank 注册原生 Webhook（`POST /v1/default/banks/{bank_id}/webhooks`），订阅 **`retain.completed`** 事件（**仅在第二阶段 `retain` 成功时触发**，携带 `document_id` 与 `status="completed"`）。第一阶段（`file_convert_retain`）或第二阶段（`retain`）失败均**不会**发该 Webhook。
- **轮询（观察失败必选）**：用第一阶段 ID 查 `GET /v1/default/banks/{bank_id}/operations/{operation_id}`（若上传时省略了 `document_id`，可从 `result_metadata.document_id` 读出系统生成的 `file_<uuid>`），再到 `GET /v1/default/banks/{bank_id}/operations?type=retain` 按 `document_id` 匹配第二阶段状态（第一阶段直接返回下游 `retain_operation_id` 的增强见 [`#7198`](https://github.com/hindsightai/hindsight/issues/7198)）。
- **控制**：取消（`DELETE /operations/{id}`）或重试（`POST /operations/{id}/retry`）均沿用原生接口。转换失败时原生会保留存储里的音频字节以便手动重试，直到重试成功（`HINDSIGHT_API_FILE_DELETE_AFTER_RETAIN=true`）或**删除整座 Bank**（单删任务记录 `delete_operation` 仅删数据库行、不会清理 `FileStorage` 音频字节）。 [原生任务接口](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/operations.mdx)

### 千帆 `topspeed` 调用与文本提取

在 `QianfanASRParser.convert(file_data: bytes, filename: str) -> str` 内执行：

- 通过 `httpx.AsyncClient`（显式拆出 `connect`/`write`/`read`/`pool` 超时以适配大 Base64 上传；在 `extensions/voice-memory/pyproject.toml` 声明 `httpx` 与 `tinytag` 依赖）向配置的千帆源地址发起 `POST /rest/2.0/speech/publiccloudspeech/v1/asr/topspeed`，Bearer 鉴权，提交 Base64 编码的 `speech`、`model=qianfan-asr-v1`、`rate=16000`、`channel=1`、自动探测出的 `format`（`"wav"` / `"mp3"` / `"m4a"`）、扩展生成的 `cuid`、`enable_detail=1`、`enable_subtitle=0`、`smooth_text=0` 与 `filter_sensitive=0`。 [千帆极速版接口](https://cloud.baidu.com/doc/qianfan-api/s/Tmwkh4e2e)
- 千帆在业务异常时仍返回 HTTP `200`（携带非零 `error_code` 与 `error_message`/`error_msg`），纯静音则返回 `result: [""]` 且不返回 `detailed_result`。任意非 200 状态码或非零 `error_code` 统一记为 `transcription_failed`；成功时优先取 `result[0]`（缺失时对 `detailed_result` 按 `begin_time` 稳定排序并以换行符拼接 `res[0]`），并将 `provider_request_id` 记录为 `detailed_result[0]["corpus_no"]`（长音频分段会带 `-0`、`-1` 后缀）。
- 无可用文本抛出异常记为 `no_usable_transcript`；HTTP/业务/结构异常记为 `transcription_failed`；ASR 请求超时（`EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS`）记为 `transcription_timeout`；遇到 `BaseException`（如壁钟超时或优雅停机触发的 `asyncio.CancelledError`）先结算关闭 `in_progress` 行再原样上抛。因为 `file_convert_retain` 默认 `0` 次自动重试，失败后直接进入 `failed`，不会重复提交 ASR 扣费。

### 错误

HTTP 层校验（鉴权、`FILES_RETAIN` 预检、非法 multipart/`request` JSON、解析器白名单、文件数及批次体积超过 `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB`）由原生 `/files/retain` 同步完成；音频体本身校验与 ASR 调用异常在 Worker 执行 `QianfanASRParser.convert()` 时发生，因 `file_convert_retain` 默认 `0` 次自动重试，失败后直接置为 `failed`，通过 `/operations/{id}` 轮询观察（失败任务的音频字节保留在 `FileStorage` 直至重试成功或删库）：

| 条件 | 执行阶段 | 行为 / 失败分类 |
| --- | --- | --- |
| 批次体积超过 `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB`（默认 `100` MB）或解析器未允许 | 原生 `/files/retain` | 写 `FileStorage` 前同步返回 HTTP `400` |
| 非音视频文档（`.pdf`、`.docx`、`.txt` 等）进入 `QianfanASRParser` | Worker（`UnsupportedFileTypeError`） | 自动顺延给回退链中的下一个解析器（如 `markitdown`） |
| 不支持媒体格式（`mp4`、`mov`、`pcm`、`amr` 等）、伪造文件头、截断 WAV、`> 3600s` 或 `> 500 MB` | Worker（`RuntimeError`，0 次重试） | 调千帆前失败退出（0 ASR 额度消耗、不记入 `asr_usage`）；传 `parser="qianfan_asr"` 时立即终止 |
| 纯静音 / 空结果 / 接口报错 / ASR 超时 | Worker（`RuntimeError`，0 次重试） | 记录进 `asr_usage`（`no_usable_transcript` / `transcription_failed` / `transcription_timeout`），单解析器下任务直接置为 `failed` |

### ASR 计费账本与查询接口

为同时兼容单租户部署与多租户 SaaS 售卖计费（例如配合 Supabase JWKS `TenantExtension` 按租户分配独立 `schema_name`，或共享 schema 按客户建独立 `bank_id`），账本统一落在一张中心化的独立扩展 schema 表 **`_omh_voice_memory.asr_usage`**（零核心表外键，以 `(tenant_schema, bank_id, bank_internal_id)` 为归属键——即使月中删除了 Bank，账单明细也不会丢，也不会因重建同名 `bank_id` 混账）。默认保留 **90 天**（`EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS`，设为 `0` 关闭自动清理，并沿用 `llm_requests` 的 `retention_days` 返回契约）。

**表结构与原生 `llm_requests` 对标**：

| 字段分组 | `_omh_voice_memory.asr_usage` 字段 | 对标与计费用途 |
| --- | --- | --- |
| 归属 | `id`（`UUID PK`）、`tenant_schema`（`TEXT NOT NULL`）、`bank_id`（`TEXT NOT NULL`）、`bank_internal_id`（`UUID NOT NULL`） | 与原生 `llm_requests` 一致按租户 + Bank 归属：`tenant_schema` 隔离租户（单租户为 `'public'`）；`bank_internal_id` 防删库重建同名混账（不额外引入多余上下文字段）。 |
| 供应商与耗时 | `provider`（`'qianfan'`）、`model`（`'qianfan-asr-v1'`）、`status`、`started_at`、`ended_at`、`deadline_at`、`duration_ms` | 命名对齐原生 `llm_requests`（`started_at`、`ended_at`、`duration_ms`）；`in_progress` + `deadline_at` 负责将 Worker 强杀兜底识别为 `unknown`。 |
| 计费时长与审计 | `input_audio_ms`（`NOT NULL`）、`provider_audio_ms`、`provider_request_id`（`corpus_no`）、`error_code`、`error` | `input_audio_ms` 作为 `timeout`/`unknown` 兜底口径；只要千帆返回即落库 `provider_audio_ms`（含纯静音 `no_usable_transcript`）。不存任何录音字节、转写文本、文件名或凭证。 |

```sql
CREATE SCHEMA IF NOT EXISTS _omh_voice_memory;

CREATE TABLE IF NOT EXISTS _omh_voice_memory.asr_usage (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_schema TEXT NOT NULL,
    bank_id TEXT NOT NULL,
    bank_internal_id UUID NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ended_at TIMESTAMPTZ,
    deadline_at TIMESTAMPTZ NOT NULL,
    duration_ms INTEGER,
    input_audio_ms INTEGER NOT NULL,
    provider_audio_ms INTEGER,
    provider_request_id TEXT,
    error_code TEXT,
    error TEXT
);

CREATE INDEX IF NOT EXISTS idx_asr_usage_bank_started
    ON _omh_voice_memory.asr_usage (tenant_schema, bank_internal_id, started_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_asr_usage_tenant_started
    ON _omh_voice_memory.asr_usage (tenant_schema, started_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_asr_usage_started
    ON _omh_voice_memory.asr_usage (started_at DESC);
CREATE INDEX IF NOT EXISTS idx_asr_usage_in_progress_deadline
    ON _omh_voice_memory.asr_usage (deadline_at) WHERE status = 'in_progress';
```

**表结构演进与迁移隔离**：
- `_omh_voice_memory.asr_usage` 由 `extensions/voice-memory/src/voice_memory/migrations/versions/`（起始版本 `0001_create_asr_usage`）独立管理，版本记录落在专属表 `_omh_voice_memory.alembic_version_ext_voice_memory`，与内核 `"<tenant_schema>".alembic_version` 完全解耦——无论是单独升级内核、单独升级 `voice-memory`、双线交叉升级还是下线该扩展，均互不干扰。
- 迁移通过 `hindsight-ext-composite` 的 `run_extension_migrations()` 在 `MemoryEngine.initialize()` 之后自动触发（覆盖 `hindsight-api` 的 `OmhLifecycleBridgeHttpExtension` 与 `omh-worker` 的 `file_parsers` 启动钩子），通过双参数 PostgreSQL Advisory Lock `(0x4F4D48, objid)` 保证多副本并发安全；支持与内核合库或通过 `EXT_VOICE_MEMORY_DATABASE_URL` / `EXT_VOICE_MEMORY_MIGRATION_DATABASE_URL` 独立分库，亦支持 `OMH_SKIP_MIGRATIONS=true` 配合预迁移 Job 发布。
- 后续对 `asr_usage` 的字段/索引演进严格遵守仓库的滚动发布 Expand-and-Contract 规范（单 head 版本链、同时提供 `upgrade()`/`downgrade()`、`CONCURRENTLY` 置于 `autocommit_block()` 内、`upgrade()` 禁止无豁免的破坏性 DDL，由 `scripts/check_extension_hygiene.py --migration-hygiene` 静态强校验）。

**查询方式**（HTTP 侧与原生 `/v1/default/banks/{bank_id}/llm-requests` 和 `/stats` 1:1 对齐；运营跨租户计费直查单表 SQL）：

| 访问路径 | 作用域与鉴权 | 返回 / 用途 |
| --- | --- | --- |
| `GET /ext/voice/v1/banks/{bank_id}/asr-usage` | 放行**租户全量调用者**与**授权的指定 Bank 受限调用者**（`refuse_knowledge_bank`、`get_bank_profile` / `validate_bank_read`、`_refuse_bank_wide_if_scoped`；Knowledge Bank 返回 `400`，Tag 受限调用者返回 `403`）；处理函数在当前租户内查出当前 `banks.internal_id` 并按 `(tenant_schema, bank_internal_id)` 过滤，确保删库重建同名 Bank 不混账 | 对齐 `LLMRequestListResponse`（`bank_id`、`total`、`limit` 默认 `50`/最大 `500`、`offset`、`items`、`retention_days`），支持按 `provider`、`model`、`status`（含 `unknown`）、`start_date`/`end_date` 筛选。 |
| `GET /ext/voice/v1/banks/{bank_id}/asr-usage/stats` | 同上（`refuse_knowledge_bank` + `get_bank_profile` + `_refuse_bank_wide_if_scoped` + `banks.internal_id` 查询） | 沿用 `LLMRequestStatsResponse` 基础结构（`bank_id`、`period` `1d`/`7d`/`30d` 或自定义区间设为 `"custom"`、`trunc` 在 `1d` 为 `hour`/其余为 `day`、`start`、`retention_days`、`buckets`）并面向计费扩展：增加顶层 `totals`、在 `totals` 与各 `bucket` 中返回时长汇总（`input_audio_ms`、`provider_audio_ms`、`provider_duration_count`），及 `split_by=model\|provider` 时的 `series: dict[str, ...]`（`attempts`、`input_audio_ms`、`provider_audio_ms`、`provider_duration_count`）；`start_date >= end_date` 或与显式 `period` 混用时返回 `422`。 |
| 运营直连 SQL（`_omh_voice_memory.asr_usage`） | 计费/出账后台服务直查（不暴露跨租户 HTTP 接口） | 一条 `GROUP BY tenant_schema, bank_id` SQL 即可拿齐所有租户用量（含月中已删 Bank），按自有单价推账单并与百度总账核对，无需像原生 `llm_requests` 那样循环扫 N 个 Schema。 |

## 3. 扩展集成与零上游修改接线

```mermaid
flowchart LR
    Client["客户端 / SDK / UI"] -->|1. 原生上传| FilesRoute["POST /v1/default/banks/{id}/files/retain"]
    FilesRoute --> Engine["MemoryEngine.submit_async_file_retain"]
    Engine -->|暂存文件| Store[("原生 FileStorage")]
    Engine -->|入队 file_convert_retain| DB[("共享 PostgreSQL (async_operations)")]
    Poller["原生 WorkerPoller（API 或 hindsight-worker）"] -->|2. 领取任务并读取字节| Store
    Poller -->|3. 音频校验并经 QianfanASRParser 转写| ASR["千帆 topspeed"]
    ASR -->|4. 记录尝试流水| UsageDB[("asr_usage 表")]
    Poller -->|5. 事务入队 retain 并删除录音| DB
    Client -->|6. 轮询 /operations 或收 retain.completed Webhook| API["hindsight-api"]
    Client -->|7. 查询 ASR 用量| UsageAPI["GET /ext/voice/.../asr-usage"]
```

### 在 API 与 Worker 两侧注册 `QianfanASRParser`（三阶段 `#7197` / `#7207` 演进路径）

上游 `v1.3.0` 目前缺少三项演进能力：API 与 Worker 两侧加载自定义 `FileParser` 的插件化 SPI（[`vectorize-io/hindsight#7197`](https://github.com/hindsightai/hindsight/issues/7197)）、向 `FileParser` 传入存储引用/流/预签名链接 `FileSource`（[`vectorize-io/hindsight#7207`](https://github.com/hindsightai/hindsight/issues/7207)），以及 `/files/retain` 入站侧流式写入 `store_stream()`（[`vectorize-io/hindsight#7208`](https://github.com/hindsightai/hindsight/issues/7208)）。

**一期（`#7197` 合入前——零修改 `upstream/hindsight/`）：**
上游 `hindsight-api` 会加载 `HttpExtension`，而独立 `hindsight-worker`（`hindsight_api/worker/main.py`）只加载 `TenantExtension`、`OperationValidatorExtension` 和 `MemoryEngine`、不加载 `HttpExtension`。为了让 `qianfan_asr` 同时存在于两端：

1. **在 `hindsight-ext-composite` 的 `ExtensionPackageManifest` 增加可选 `file_parsers` 声明**（例如 `"voice_memory.parser:create_qianfan_parser"`），并在 `_needs_lifecycle_bridge()` 中将非空 `file_parsers` 纳入桥接触发条件：
   - **API 侧**：`http.py` 在 `create_app()` 内会先同步调用 `OmhLifecycleBridgeHttpExtension.get_router(memory)`，之后 FastAPI `lifespan()` 才执行 `await memory.initialize()` 并立即创建 `poller_task`（`http.py#L4581`）。因此在 `get_router(memory)` 内包装 `memory.initialize`：在 `await orig_init()` 之后紧接着跑完 `_run_manifest_migrations`（尊重 `_run_migrations` / `OMH_SKIP_MIGRATIONS`）并同步注册激活的 `file_parsers` 到 `memory._parser_registry`，确保在 `poller_task` 启动以及 `tenant_extension.on_startup()`（例如 Supabase JWKS 拉取）让出事件循环之前，表结构和解析器都已就绪（`on_startup()` 保留对已初始化引擎的幂等兜底；`on_shutdown()` 负责调用解析器 `close()` 钩子）。
   - **Worker 侧**：在 `hindsight-ext-composite` 导出 `omh-worker` 入口脚本（`hindsight_ext_composite.worker:main`），由 `docker/omh-bin/hindsight-worker` 调用（非 Docker 环境亦可通过 `omh-bootstrap omh-worker` 启动），在 `hindsight_api.worker.main:main()` 外层包装 `MemoryEngine.initialize` 与 `MemoryEngine.close`：`MemoryEngine.initialize()` 结束后立即对声明了 `file_parsers` 且含迁移的激活包执行迁移（受 `hindsight-ext-composite` 的 PostgreSQL Advisory Lock 并发串行化保护，除非显式设置了 `OMH_SKIP_MIGRATIONS=true`，此时需确保外部迁移先行），并在 `WorkerPoller` 启动前注册激活的 `file_parsers`；停机执行 `MemoryEngine.close()` 时调用解析器 `close()` 释放独立数据库连接池。
2. **Base64 传参**：`QianfanASRParser` 接收 `file_data: bytes`，在 `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB`（及千帆 500 MB 硬上限）内以 Base64 `speech` 调用千帆 `topspeed`。
3. **与 `MarkitdownParser` 共存**：上游 `v1.3.0` 的 `FileParserRegistry.convert_with_fallback()` 对 `UnsupportedFileTypeError` 与普通 `Exception`（含 `RuntimeError`）都会继续尝试下一解析器，且 `MarkitdownParser.supports()` 对 `.mp3`/`.wav` 返回 `True`。因此，期望失败即止的语音调用方应显式传入 **`parser="qianfan_asr"`**；使用默认混合链 `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown` 时，非音视频文档会靠 `UnsupportedFileTypeError` 顺延给 `markitdown`。

**二期（[`#7197`](https://github.com/hindsightai/hindsight/issues/7197) 合入后——官方插件化 `FileParser` SPI）：**
- 删除 `hindsight-ext-composite` 里对 `MemoryEngine.initialize` / `close` 的临时包装、私有 `_parser_registry` 注入以及 `omh-worker` 解析器接线，改为直接对接上游官方 `FileParser` SPI 注册 `QianfanASRParser`；在 `#7207` 落地前继续沿用 `bytes` + Base64 `speech`。

**三期（[`#7207`](https://github.com/hindsightai/hindsight/issues/7207) 合入，配合 [`#7208`](https://github.com/hindsightai/hindsight/issues/7208) 打通端到端流式）：**
- 让 `QianfanASRParser` 实现上游新的 `FileSource` / 流式接口（`#7207`），在配置了对象存储时直接通过 `FileStorage.get_download_url()` 传 `speech_url` 消除 Worker Base64 内存开销；配合 `#7208`（`/files/retain` 入站切到 `FileStorage.store_stream()`）消除 API 侧整包读入内存，从而在不改动 HTTP 上传契约的前提下把 `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB` 安全放宽至千帆 500 MB 上限。

### 在 `FileParser.convert` 内归属 `asr_usage`

整体行为与原生解析器（`IrisParser`、`LlamaParseParser`）保持一致，**不入侵拦截 `MemoryEngine._handle_file_convert_retain`**：
- **数据库连接池**：`create_qianfan_parser(memory)` 在同库部署下直接复用 `memory._pool`，若配置了 `EXT_VOICE_MEMORY_DATABASE_URL` 则懒建扩展连接池，并在停机时经解析器 `close()` 释放。
- **租户与 Bank 上下文**：必须调用 `hindsight_api.schema_context.get_current_schema()`（单租户默认 schema 下 `poller.py#L1358-L1363` 会剥离 `_schema` 使 `_current_schema.get()` 返回 `None`，`get_current_schema()` 会安全回退到 `get_config().database_schema`，即 `'public'`），并读取 `hindsight_api.engine.bank_life._job_bank`（[`bank_life.py#L31`](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/bank_life.py#L31)）获取 `bank_id` 与 `internal_id`（若在 `MemoryEngine` 之外单测直调导致 `_job_bank.get()` 为 `None`，则优雅跳过 `asr_usage` 落库而非触犯 `NOT NULL`）。

本地校验失败会在调用千帆前直接拦截，**不写入 `asr_usage`**。确认校验通过、准备调千帆前，`QianfanASRParser` 向 `_omh_voice_memory.asr_usage` 提交带 `deadline_at = started_at + connect(10s) + write(120s) + EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS + 30s 宽限` 的 `in_progress` 行，并在完成、`Exception` 或 `BaseException`（如 `asyncio.CancelledError`）时按尝试 ID 幂等更新状态；超过 `deadline_at` 仍为 `in_progress` 的崩溃遗留记录按 `unknown` 展示与过滤，超过 `EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS` 的旧记录由写入/查询时的节流清理删掉。如需对接外部全局计费插件，可在成功路径的 `OperationValidatorExtension.on_file_convert_complete` 中联动。

### 指标与 Grafana 看板

- **OTel 懒加载注册**：`hindsight-worker` 中 `initialize_metrics()` 在 `memory.initialize()` **之后**的 `create_worker_app()` 内执行（[`worker/main.py#L149`](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/worker/main.py#L149)）。在首次请求/转写时懒初始化 `opentelemetry.metrics.get_meter("voice_memory")` 指标，即可无缝输出到 API 与 Worker 两侧 `/metrics`。
- **Grafana**：上游自带的 `hindsight-operations.json` 将 `file_convert_retain` 合并统计在通用 `operation="retain"` 计数内，且不包含异步队列深度或槽位面板。因此扩展随附一张独立的 `monitoring/grafana/dashboards/voice-memory.json`（位于本扩展包内，不修改上游看板），一并涵盖 `hindsight_async_operations{operation_type="file_convert_retain"}` 队列深度/状态面板（需开启默认关闭的 `HINDSIGHT_API_METRICS_BACKLOG_ENABLED=true`），以及 ASR 成功率、错误分类、处理音频时长与 P50/P95 延迟面板。

### 环境变量

在 API 与 Worker 部署均配置 `OMH_ENABLED_EXTENSIONS=voice_memory`。`EXT_VOICE_MEMORY_QIANFAN_API_KEY` 不列入 Manifest 全局 `required_envs`，而是在 `QianfanASRParser` 执行 ASR 时校验，确保纯接入层的无状态 API 副本无需持有 ASR 密钥也能处理入队与 `/files/retain` 白名单检查。

| 变量 | 默认值或要求 | 含义 |
| --- | --- | --- |
| `EXT_VOICE_MEMORY_QIANFAN_API_KEY` | 执行 ASR 时必填 | 千帆 `topspeed` API Key。 |
| `EXT_VOICE_MEMORY_QIANFAN_BASE_URL` | `https://aip.baidubce.com` | 千帆 HTTPS 源地址。 |
| `EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS` | `3600`（1 小时） | 允许的最大音频时长（千帆硬上限）。体积直接复用原生 `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB`（默认 `100` MB），并在代码内强制不超过千帆 500 MB 上限。 |
| `EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS` | `600` | 调用千帆 `topspeed` 的读取超时（`httpx.Timeout` 拆分为 `connect=10s`、`write=120s`、`pool=10s`、`read=600s`，位于 `WorkerPoller` 3600s `retain_wall_timeout` 之内）。PoC 实测 54 分钟 M4A 仅耗时 `9.89s`、88.3 MB WAV 耗时 `12.57s`，设 `600s` 为高峰波动留足余量。 |
| `EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS` | `90` | `_omh_voice_memory.asr_usage` 明细保留天数（设为 `0` 关闭自动清理，并对应接口 `retention_days` 字段）。 |
| `EXT_VOICE_MEMORY_DATABASE_URL` | Hindsight 解析后的 PostgreSQL 主库 | 可选的扩展用量库覆盖地址。 |
| `EXT_VOICE_MEMORY_MIGRATION_DATABASE_URL` | 沿用仓库迁移优先级 | 可选的迁移凭证。 |

## 4. 音频校验（内聚在 `QianfanASRParser` 内）

- **允许格式**：仅接收 **`wav`**（用 Python 标准库 `wave` 校验标准 PCM 位宽、非零帧数及帧完整性）、**`mp3`** 与 **`m4a`**（用纯 Python、MIT 协议、零二进制依赖的 `tinytag` 校验头部、非零时长、采样率与声道数，不引入 `ffmpeg`）。
- **拦截范围**：视频容器（`mp4`、`mov`）、无头裸 `pcm`、老式 `amr`、0 字节/截断音频及伪造后缀文件。
- **解析与回退判定**：`QianfanASRParser.convert()` 在 Worker 侧调用千帆**之前**执行校验（`≤ 3600s` 且 `≤ 500 MB`），完全遵循上游 `FileParser` 契约：非音视频后缀/内容（`.pdf`、`.docx`、`.txt` 等）抛出 `UnsupportedFileTypeError`；不合规音视频、视频容器或损坏音频抛出 `RuntimeError`（`0` 次重试、`0` 千帆额度消耗、不记入 `asr_usage`）。音频上传推荐显式指定 `parser="qianfan_asr"`，确保 `convert_with_fallback()` 在失败时不会继续尝试 `markitdown`。
- **采样率/声道策略（PoC 已实测确认）**：实测证明千帆 `topspeed` 在 `rate=16000` 下会自动重采样 48 kHz 双声道 `wav` 与 `m4a` 并输出准确转写，因此校验层保留对非 16 kHz / 双声道纯音频的放行，不做冗余拒收。

## 5. 演进边界

| 触发条件 | 后续变更 |
| --- | --- |
| 上游合入 [`#7197`](https://github.com/hindsightai/hindsight/issues/7197)（二期） | 移除 `hindsight-ext-composite` 中临时的 `MemoryEngine.initialize` / `close` 包装，切换为官方 `FileParser` SPI。 |
| 上游合入 [`#7207`](https://github.com/hindsightai/hindsight/issues/7207) + [`#7208`](https://github.com/hindsightai/hindsight/issues/7208)（三期），或合入前录音已超过内存上限 | 实现存储引用 `FileSource` + `speech_url`（`#7207`）与入站流式写入（`#7208`），端到端放宽至 500 MB / 1 小时（若在此之前急需突破 100 MB 且上游未合入，可转向独立的扩展侧任务队列 + `speech_url` 架构）。 |
| 超长录音触及千帆 `topspeed` 服务端 HTTP 超时 | 在 `QianfanASRParser` 内部切换为 `qianfan:file_task`（`llm/voice/create` + `llm/voice/query`），或演进至可恢复任务轮询。 |
| 需要对非 16 kHz 录音做服务端转码或从 MP4/MOV 抽取音轨 | 在 Worker 侧显式增加 `ffmpeg` 预处理步骤。 |
| 接入其他 ASR 引擎（如 Whisper） | 新增第二个 `FileParser` 或在 parser 内部抽象 `ASRProvider` 接口。 |

## 6. 设计核查与验收

| 原则 | 核查结果 |
| --- | --- |
| 第一性原理 | 语音入库与原生 `file_convert_retain` 本质同构；将千帆实现为原生 `FileParser`，彻底复用排队、存储、清理、取消、重试与 Webhook 机制。 |
| 奥卡姆剃刀 | 零自建上传接口、零平台管理员 HTTP 接口与密钥、零自建任务表、零自建 `SKIP LOCKED` 调度器、零自定义任务状态接口；核心仅 1 个 `QianfanASRParser` + 1 张中心化 `_omh_voice_memory.asr_usage` 账本（运营单 SQL 出账）及 2 个对标原生的 Bank 查询接口，完全贴合原生 `/files/retain` + `/operations` + `retain.completed` Webhook。 |
| 面向未来 | `FileParserRegistry` 回退链让 `qianfan_asr` 与 `markitdown`/`iris` 隔离共存，并将 ASR 计量独立沉淀在 `asr_usage` 中；后续上游合入 `#7207`/`#7208` 后可在原生 `FileParser` 体系内平滑演进至 `speech_url` 与流式上传。 |

实现前已用真实千帆 Key 完成 `topspeed` PoC 实测：验证了 `Bearer bce-v3/...` + `model="qianfan-asr-v1"` 鉴权、`smooth_text=0` 保留自我纠正、48 kHz 双声道 `wav`/`m4a` 自动重采样、纯静音返回 HTTP 200 `result: [""]`（无 `detailed_result`）及空音频返回 `error_code=-5000`、长音频多段 `corpus_no` 后缀（`-0`/`-1`）、54 分钟 M4A（`3,266,550 ms`）耗时 `9.89s`，以及 `88.3 MB` WAV（`117.8 MB` Base64）耗时 `12.57s`。（`mp3` 仍按 `tinytag` 与千帆契约支持，因本地无 MP3 编码器未在本次 PoC 实时录制测试。）

实现后验收覆盖：
- `QianfanASRParser.convert()` 校验门禁：超过 `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB` 在原生 `/files/retain` 同步 `400` 拒收；传 `parser="qianfan_asr"` 提交 `mp4`/`mov`/`pcm`/`amr`、截断 WAV、伪造后缀、`>3600s` 或 `>500 MB` 时，在 Worker 调千帆前直接 `failed`（`0` 次重试、`0` 千帆调用、不写 `asr_usage`）。
- `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown` 共存测试：合规音频进千帆，`.pdf`/`.txt` 自动顺延给 `markitdown`。
- 分布式拓扑验证（`hindsight-api` + 经 `omh-bootstrap` 启动的独立 `hindsight-worker`）：两侧均注册 `qianfan_asr`，无千帆 Key 的 API 副本通过 `/files/retain` 正常入队，Worker 完成 ASR、按 `bank_internal_id` 记 `asr_usage`、入队 `retain`、触发 `retain.completed` Webhook 并自动删除临时录音。
- `asr-usage` / `/stats` 查询（Bank 级 `/banks/{bank_id}/asr-usage*` 的单租户 `'public'` 与多租户 `tenant_schema` 隔离、`validate_bank_read` / `_refuse_bank_wide_if_scoped` 权限校验、运营单 SQL 跨租户及已删 Bank 汇总、90 天保留期、超时崩溃 `unknown` 状态）、API 与 Worker 两侧 `/metrics` 指标，以及与 `hindsight-operations.json` 并排导入 Grafana 看板。
