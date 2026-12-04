# `voice-memory` backend design

[简体中文](DESIGN.zh-CN.md)

Architecture and design specification for the repository's pinned Hindsight `v1.3.0` baseline (`937886199e0e3443f41f4d8180a16b12cc95c547`), built directly on Hindsight's native `FileParser` + `/files/retain` pipeline.

## 1. Goal

Customers ingest voice recordings into a Hindsight Memory Bank so agents can search extracted memories through native text `recall`. [Native recall](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/recall.mdx)

Instead of duplicating Hindsight's ingestion endpoints, job table, worker poller, and operation status APIs, this design implements Baidu AI Cloud Qianfan's high-speed ASR (`topspeed`) as a **native `FileParser` (`qianfan_asr`)** alongside `markitdown` / `iris` / `llama_parse`:

- **Upload, auth, batch size checks, queueing, scheduling, retries, storage cleanup, progress, cancellation, and webhooks** all reuse Hindsight's native `POST /v1/default/banks/{bank_id}/files/retain`, `FileStorage`, `async_operations`, `WorkerPoller`, `/operations`, and `retain.completed` webhooks.
- **Audio validation runs directly inside `QianfanASRParser.convert()`** before calling Qianfan, so malformed WAVs, unsupported media containers (`mp4`/`mov`/`pcm`/`amr`), and over-duration (>1 hour) or over-500 MB recordings fail immediately (`0` retries) without consuming ASR quota.
- **ASR-specific observability** (`asr_usage` 90-day history/stats APIs, OTel `/metrics`, and a standalone Grafana dashboard) is the only net-new business surface.

## 2. HTTP contract & native workflow

All ingestion, bank management, and operation tracking follow Hindsight's native APIs (`Authorization`, tenant auth, Bank aliases, and Bank permissions). Extension routes are limited strictly to read-only ASR usage endpoints. [Native files API](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/api/http.py#L10057-L10217)

### Ingestion route

Voice recordings use Hindsight's **native `POST /v1/default/banks/{bank_id}/files/retain`** endpoint unchanged (`HINDSIGHT_API_ENABLE_FILE_UPLOAD_API=true`, the native default), working out of the box with official Hindsight SDKs and the Control Plane UI:

- Callers specify `parser="qianfan_asr"` in `FileRetainRequest` (request-level or per-file in `files_metadata`), or deploy with server default `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown`.
- Native `files/retain` synchronously enforces tenant/Bank auth, `FILES_RETAIN` precheck, tag write permissions, parser allowlist validation, file count (`HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE`), and total batch size (`HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB`, default `100` MB -> synchronous HTTP `400`) **before** staging bytes in `FileStorage` or enqueueing `file_convert_retain`.
- Standard `FileRetainMetadata` fields (`context`, `timestamp`, `document_id`, `tags`, `metadata`, `strategy`) and batch multi-file uploads are inherited with zero extension-side wrappers.

> [!NOTE]
> Because `FileParser.convert(file_data: bytes, filename: str)` receives raw bytes in worker memory, `voice-memory` relies on Hindsight's native `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB` (default `100` MB) as the HTTP batch size gate, while enforcing Qianfan's `500 MB` hard ceiling inside `QianfanASRParser.convert()` if the native batch limit is raised higher for documents. At `100` MB, Base64 `speech` expands to ~133 MB JSON (covering 1-hour `mp3`/`m4a` at ~15–30 MB and up to ~54 minutes of 16 kHz mono 16-bit PCM WAV; raise `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB=120` if full 1-hour ~110 MiB WAV files are expected, sizing worker RAM per `HINDSIGHT_API_WORKER_MAX_SLOTS`).

### Progress observation & two-stage native lifecycle

Once queued, callers observe and manage the job exclusively through Hindsight's native `/operations` and `/webhooks` APIs (zero custom job endpoints):

1. **Stage 1 (`file_convert_retain`)**: `POST .../files/retain` returns this stage's `operation_id`. Worker runs `QianfanASRParser` -> writes `asr_usage` -> atomically in one transaction inserts Stage 2 (`retain`) and marks Stage 1 `completed`, then deletes the audio bytes when `HINDSIGHT_API_FILE_DELETE_AFTER_RETAIN=true` (native default).
2. **Stage 2 (`retain`)**: `WorkerPoller` runs LLM fact extraction and indexing on the stored transcript.

How callers track completion to searchable memories:
- **Push on success (`retain.completed`)**: Register a native webhook (`POST /v1/default/banks/{bank_id}/webhooks`) for **`retain.completed`** (emitted **only when Stage 2 `retain` succeeds**, delivering `document_id` and `status="completed"`). Failures on Stage 1 (`file_convert_retain`) or Stage 2 (`retain`) do **not** emit webhooks.
- **Polling (required to observe failures)**: Read Stage 1 via `GET /v1/default/banks/{bank_id}/operations/{operation_id}` (`result_metadata.document_id` reveals the generated `document_id` if omitted at upload), then match Stage 2 by `document_id` in `GET /v1/default/banks/{bank_id}/operations?type=retain` (direct Stage 1 -> Stage 2 `retain_operation_id` linking is tracked upstream in [`#7198`](https://github.com/hindsightai/hindsight/issues/7198)).
- **Control**: Cancel (`DELETE /operations/{id}`) or retry (`POST /operations/{id}/retry`) using native endpoints. Failed `file_convert_retain` jobs retain their audio bytes in `FileStorage` for manual retry until retry succeeds (`HINDSIGHT_API_FILE_DELETE_AFTER_RETAIN=true`) or **bank deletion** (`delete_operation` deletes only the DB operation row). [Native operations API](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/operations.mdx)

### Qianfan `topspeed` & transcript extraction

Inside `QianfanASRParser.convert(file_data: bytes, filename: str) -> str`:

- Call `POST /rest/2.0/speech/publiccloudspeech/v1/asr/topspeed` at the configured Qianfan origin via `httpx.AsyncClient` (explicit `connect`/`write`/`read`/`pool` timeouts for large Base64 bodies; `httpx` + `tinytag` declared in `extensions/voice-memory/pyproject.toml`) with Bearer auth, Base64-encoded `speech`, `model=qianfan-asr-v1`, `rate=16000`, `channel=1`, auto-detected `format` (`"wav"`, `"mp3"`, or `"m4a"`), generated `cuid`, `enable_detail=1`, `enable_subtitle=0`, `smooth_text=0`, and `filter_sensitive=0`. [High-speed API](https://cloud.baidu.com/doc/qianfan-api/s/Tmwkh4e2e)
- Qianfan returns HTTP `200` even for provider errors (`error_code != 0`, using `error_message` or `error_msg`) and returns `result: [""]` without `detailed_result` for silence. Treat any non-200 status or non-zero `error_code` as `transcription_failed`, prefer usable text in `result[0]` (falling back to `detailed_result` sorted stably by `begin_time` and joining `res[0]` with newlines), and set `provider_request_id` to `detailed_result[0]["corpus_no"]` (noting multi-chunk long audio emits `-0`, `-1` suffixes across items).
- Empty usable text raises a clear error (`no_usable_transcript`), HTTP/provider/schema failures raise `transcription_failed`, HTTP client timeouts (`EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS`) raise `transcription_timeout`, and `BaseException` (`asyncio.CancelledError` from wall-timeout or worker drain) settles the `in_progress` row before re-raising. Because `file_convert_retain` has `0` automatic retries, failures immediately settle as `failed` without re-billing ASR.

### Errors

HTTP upload-time validation (auth, `FILES_RETAIN` precheck, malformed multipart/`request` JSON, parser allowlist, file count, batch size `> HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB`) is handled synchronously by native `/files/retain`. Audio-level and ASR errors occur asynchronously inside `QianfanASRParser.convert()` on `file_convert_retain` (`0` automatic retries), settle as `failed`, and are observed via `/operations/{id}` polling (failed jobs retain audio bytes in `FileStorage` until retried to completion or bank deletion):

| Condition | Execution stage | Behavior / error |
| --- | --- | --- |
| Batch exceeds `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB` (default `100` MB) or disallowed parser | Native `/files/retain` | Synchronous HTTP `400` before `FileStorage` write |
| Non-audio document (`.pdf`, `.docx`, `.txt`, etc.) sent to `QianfanASRParser` | Worker (`UnsupportedFileTypeError`) | Falls back to next parser in chain (`markitdown`, etc.) |
| Unsupported media (`mp4`, `mov`, `pcm`, `amr`, etc.), spoofed header, truncated WAV, `> 3600s`, or `> 500 MB` | Worker (`RuntimeError`, 0 retries) | Fails before Qianfan call (`0` ASR quota spent, no `asr_usage` row); stops immediately when `parser="qianfan_asr"` |
| Silence / empty transcript / provider error / ASR timeout | Worker (`RuntimeError`, 0 retries) | Recorded in `asr_usage` (`no_usable_transcript` / `transcription_failed` / `transcription_timeout`) and settled as `failed` (when single-parser) |

### ASR usage ledger & billing query APIs

To support both single-tenant deployments and multi-tenant SaaS billing (e.g., Supabase JWKS `TenantExtension` with per-tenant `schema_name`, or shared schema with per-customer `bank_id`), rows live in a single centralized extension schema table **`_omh_voice_memory.asr_usage`** (zero core FKs; keyed by `(tenant_schema, bank_id, bank_internal_id)` so usage survives bank deletion and avoids `bank_id` reuse collisions). Default retention is **90 days** (`EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS`, `0` disables pruning, matching `llm_requests`'s `retention_days` semantics).

**Schema alignment with native `llm_requests`**:

| Column group | `_omh_voice_memory.asr_usage` columns | Parity & billing purpose |
| --- | --- | --- |
| Identity & tenant | `id` (`UUID PK`), `tenant_schema` (`TEXT NOT NULL`), `bank_id` (`TEXT NOT NULL`), `bank_internal_id` (`UUID NOT NULL`) | Mirrors `llm_requests`'s tenant+bank attribution: `tenant_schema` isolates tenants (`'public'` in single-tenant), `bank_internal_id` survives bank delete/recreate (no extra context columns needed). |
| Provider & timing | `provider` (`'qianfan'`), `model` (`'qianfan-asr-v1'`), `status`, `started_at`, `ended_at`, `deadline_at`, `duration_ms` | Matches `llm_requests` (`started_at`, `ended_at`, `duration_ms`); `in_progress` + `deadline_at` surfaces worker crashes as `unknown`. |
| Billable duration & audit | `input_audio_ms` (`NOT NULL`), `provider_audio_ms`, `provider_request_id` (`corpus_no`), `error_code`, `error` | `input_audio_ms` covers `timeout`/`unknown` fallback; `provider_audio_ms` records Qianfan `audio_duration` whenever returned (including silence/`no_usable_transcript`). No audio bytes, transcripts, filenames, or credentials stored. |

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

**Schema evolution & migration isolation**:
- `_omh_voice_memory.asr_usage` is owned exclusively by `extensions/voice-memory/src/voice_memory/migrations/versions/` (starting at `0001_create_asr_usage`) and tracked in its own isolated version table `_omh_voice_memory.alembic_version_ext_voice_memory`—completely decoupled from Hindsight core's `"<tenant_schema>".alembic_version` so core upgrades, `voice-memory` upgrades, and enabling/disabling the extension never interfere with each other.
- Migrations run automatically via `hindsight-ext-composite`'s `run_extension_migrations()` after `MemoryEngine.initialize()` in both `hindsight-api` (`OmhLifecycleBridgeHttpExtension`) and `omh-worker` (for `file_parsers` manifests), serialized across replicas by PostgreSQL advisory lock `(0x4F4D48, objid)`, and respect `EXT_VOICE_MEMORY_DATABASE_URL` / `EXT_VOICE_MEMORY_MIGRATION_DATABASE_URL` (supporting shared DB or dedicated billing DB) as well as `OMH_SKIP_MIGRATIONS=true` for pre-deploy migration jobs.
- Future schema changes to `asr_usage` follow the repository's expand-and-contract rules (single-head revision chain, `upgrade()` + `downgrade()`, `CONCURRENTLY` wrapped in `autocommit_block()`, no unannotated destructive DDL in `upgrade()`, enforced by `scripts/check_extension_hygiene.py --migration-hygiene`).

**HTTP query APIs** (1:1 symmetric with native `/v1/default/banks/{bank_id}/llm-requests` and `/stats`, plus centralized SQL for operator billing):

| Access path | Scope & authorization | Result |
| --- | --- | --- |
| `GET /ext/voice/v1/banks/{bank_id}/asr-usage` | Tenant-wide + authorized Bank-scoped callers (`refuse_knowledge_bank`, `get_bank_profile` / `validate_bank_read`, `_refuse_bank_wide_if_scoped`; rejects Knowledge Banks `400` and Tag-scoped callers `403`); handler resolves current `banks.internal_id` and filters by `(tenant_schema, bank_internal_id)` so recreated banks never inherit deleted-bank rows | Mirrors `LLMRequestListResponse` (`bank_id`, `total`, `limit` default `50`/max `500`, `offset`, `items`, `retention_days`); filters by `provider`, `model`, `status` (including `unknown`), `start_date`, `end_date`. |
| `GET /ext/voice/v1/banks/{bank_id}/asr-usage/stats` | Same as above (`refuse_knowledge_bank` + `get_bank_profile` + `_refuse_bank_wide_if_scoped` + `banks.internal_id` lookup) | Follows `LLMRequestStatsResponse` (`bank_id`, `period` `1d`/`7d`/`30d` or `"custom"` when `start_date`/`end_date` are provided, `trunc` `hour` on `1d` / `day` otherwise, `start`, `retention_days`, `buckets`) and extends it for billing with top-level `totals`, audio duration sums (`input_audio_ms`, `provider_audio_ms`, `provider_duration_count`) per bucket/total, and `series: dict[str, ...]` (`attempts`, `input_audio_ms`, `provider_audio_ms`, `provider_duration_count`) when `split_by=model\|provider` (`422` if `start_date >= end_date` or combined with an explicit `period`). |
| Operator SQL query (`_omh_voice_memory.asr_usage`) | Direct read by billing service / BI (no public cross-tenant admin HTTP surface) | One SQL `GROUP BY tenant_schema, bank_id` aggregates all tenants (including deleted banks mid-cycle) for custom-priced SaaS invoicing and Baidu bill reconciliation, with zero multi-schema loops. |

## 3. Extension integration & zero-upstream-edits wiring

```mermaid
flowchart LR
    Client["Client / SDK / UI"] -->|1. Native upload| FilesRoute["POST /v1/default/banks/{id}/files/retain"]
    FilesRoute --> Engine["MemoryEngine.submit_async_file_retain"]
    Engine -->|Stage bytes| Store[("Native FileStorage")]
    Engine -->|Enqueue file_convert_retain| DB[("Shared PostgreSQL (async_operations)")]
    Poller["Native WorkerPoller (API or hindsight-worker)"] -->|2. Claim & retrieve bytes| Store
    Poller -->|3. Validate audio & call QianfanASRParser| ASR["Qianfan topspeed"]
    ASR -->|4. Record attempt| UsageDB[("asr_usage table")]
    Poller -->|5. Queue retain & delete audio| DB
    Client -->|6. Poll /operations or receive retain.completed webhook| API["hindsight-api"]
    Client -->|7. Query ASR usage| UsageAPI["GET /ext/voice/.../asr-usage"]
```

### Registering `QianfanASRParser` in both API and Worker (3-phase `#7197` / `#7207` roadmap)

Upstream `v1.3.0` currently lacks a pluggable out-of-band `FileParser` SPI (tracked in [`vectorize-io/hindsight#7197`](https://github.com/hindsightai/hindsight/issues/7197)), storage reference/stream/presigned-URL input on `FileParser` (`convert` receives only `bytes`, tracked in [`vectorize-io/hindsight#7207`](https://github.com/hindsightai/hindsight/issues/7207)), and streaming `/files/retain` upload ingress (`store_stream()`, tracked separately in [`vectorize-io/hindsight#7208`](https://github.com/hindsightai/hindsight/issues/7208)).

**Phase 1 (before `#7197` merges — zero `upstream/hindsight/` edits):**
Upstream `hindsight-api` loads `HttpExtension`, whereas dedicated `hindsight-worker` (`hindsight_api/worker/main.py`) loads `TenantExtension`, `OperationValidatorExtension`, and `MemoryEngine`—not `HttpExtension`. To let `qianfan_asr` coexist cleanly across both processes:

1. **Extend `ExtensionPackageManifest` in `hindsight-ext-composite`** with an optional `file_parsers` declaration (`"voice_memory.parser:create_qianfan_parser"`), and have `_needs_lifecycle_bridge()` trigger when `file_parsers` is non-empty:
   - **In `hindsight-api`**: Inside `create_app()`, `http.py` calls `OmhLifecycleBridgeHttpExtension.get_router(memory)` **before** FastAPI `lifespan()` runs `await memory.initialize()` and spawns `poller_task` (`http.py#L4581`). Wrapping `memory.initialize` in `get_router(memory)` so it runs `await orig_init()`, runs `_run_manifest_migrations` (respecting `_run_migrations` / `OMH_SKIP_MIGRATIONS`), and registers active manifest parsers onto `memory._parser_registry` guarantees both `_omh_voice_memory.asr_usage` and `qianfan_asr` are ready **before** `poller_task` starts or `tenant_extension.on_startup()` (e.g., Supabase JWKS fetch) yields (`on_startup()` keeps an idempotent fallback for pre-initialized engines; `on_shutdown()` closes any parser `close()` hook).
   - **In `hindsight-worker`**: Export an `omh-worker` runner script (`hindsight_ext_composite.worker:main`) invoked by `docker/omh-bin/hindsight-worker` (and `omh-bootstrap omh-worker` outside Docker) that wraps `MemoryEngine.initialize` and `MemoryEngine.close` around `hindsight_api.worker.main:main()`: after `MemoryEngine.initialize()` finishes, it runs migrations for active manifests declaring `file_parsers` (serialized safely by composite's PostgreSQL advisory lock unless `OMH_SKIP_MIGRATIONS=true`, in which case external migrations must precede worker start) and registers active manifest parsers onto `memory._parser_registry` before `WorkerPoller` starts; on `MemoryEngine.close()`, it calls `close()` on extension parsers to close any dedicated DB pool.
2. **Base64 transport**: `QianfanASRParser` reads `file_data: bytes` and submits Base64 `speech` within `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB` (and Qianfan's 500 MB hard cap).
3. **Coexistence with `MarkitdownParser`**: Because upstream `v1.3.0`'s `FileParserRegistry.convert_with_fallback()` continues to the next parser on both `UnsupportedFileTypeError` and `Exception` (`RuntimeError`)—and `MarkitdownParser.supports()` matches `.mp3`/`.wav`—audio callers who want strict failure without fallback should pass **`parser="qianfan_asr"`**. Deployments handling mixed uploads via default chain `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown` route non-audio files (`UnsupportedFileTypeError`) to `markitdown`.

**Phase 2 (after [`#7197`](https://github.com/hindsightai/hindsight/issues/7197) merges — Pluggable `FileParser` SPI):**
- Delete the temporary `MemoryEngine.initialize` / `close` wrappers, `ExtensionPackageManifest.file_parsers` registry injection, and `omh-worker` parser wiring from `hindsight-ext-composite`; wire `QianfanASRParser` through the official upstream `FileParser` configuration SPI while keeping Base64 `speech` transport (`bytes`) until `#7207` lands.

**Phase 3 (after [`#7207`](https://github.com/hindsightai/hindsight/issues/7207) merges, paired with [`#7208`](https://github.com/hindsightai/hindsight/issues/7208) for end-to-end streaming):**
- Implement the storage-backed `FileSource` / stream hook in `QianfanASRParser` (`#7207`) to pass `FileStorage.get_download_url()` as `speech_url` when object storage is configured, removing worker Base64 RAM; pair with `#7208` (`FileStorage.store_stream()` on `/files/retain` ingress) to remove API-side whole-file buffering so `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB` can safely rise up to Qianfan's 500 MB limit end-to-end without changing the HTTP upload contract.

### Attributing `asr_usage` inside `FileParser.convert`

Keeping `QianfanASRParser` identical in behavior to native parsers (`IrisParser`, `LlamaParseParser`) without patching `MemoryEngine._handle_file_convert_retain`:
- **Database pool**: `create_qianfan_parser(memory)` reuses `memory._pool` when targeting Hindsight's primary PostgreSQL DB, or lazily initializes an extension pool closed via parser `close()` on shutdown when `EXT_VOICE_MEMORY_DATABASE_URL` is configured.
- **Tenant & bank context**: Call `hindsight_api.schema_context.get_current_schema()` (falling back cleanly to `get_config().database_schema`, i.e., `"public"` in single-tenant mode where `poller.py#L1358-L1363` strips `_schema` so `_current_schema.get()` is `None`) and read `hindsight_api.engine.bank_life._job_bank` ([`bank_life.py#L31`](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/bank_life.py#L31)) for `bank_id` / `internal_id` (if `_job_bank.get()` is `None`, e.g., standalone unit tests outside `MemoryEngine`, skip `asr_usage` persistence rather than failing on `NOT NULL`).

Local audio validation failures stop before Qianfan and write **no** `asr_usage` row. Right before calling Qianfan, `QianfanASRParser` commits an `in_progress` row (with `deadline_at = started_at + 10s connect + 120s write + EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS + 30s grace`) into `_omh_voice_memory.asr_usage`, then updates it idempotently on `Exception`, `BaseException` (`asyncio.CancelledError`), or completion (rows past `deadline_at` surface and filter as `unknown`, and rows older than `EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS` are pruned via throttled cleanup on writes/reads). Optionally, `OperationValidatorExtension.on_file_convert_complete` can emit external billing events on success.

### Metrics & Grafana dashboard

- **Lazy OTel instrument initialization**: In `hindsight-worker`, `initialize_metrics()` runs inside `create_worker_app()` *after* `memory.initialize()` ([`worker/main.py#L149`](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/worker/main.py#L149)). Lazily obtaining `opentelemetry.metrics.get_meter("voice_memory")` instruments on first conversion/request ensures metrics appear cleanly on both API and worker `/metrics` endpoints.
- **Grafana**: Upstream `hindsight-operations.json` aggregates `file_convert_retain` under generic `operation="retain"` counters and does not plot queue depth or worker slots. Ship a standalone `extensions/voice-memory/monitoring/grafana/dashboards/voice-memory.json` covering both `hindsight_async_operations{operation_type="file_convert_retain"}` queue/status panels (requires setting `HINDSIGHT_API_METRICS_BACKLOG_ENABLED=true`, which defaults to `False`) and ASR-specific panels (outcomes, failure/timeout rates, processed audio duration, P50/P95 ASR latency) without editing upstream dashboards.

### Environment variables

Enable `voice_memory` in `OMH_ENABLED_EXTENSIONS` on both API and worker workloads. Omit `EXT_VOICE_MEMORY_QIANFAN_API_KEY` from Manifest `required_envs` and validate it inside `QianfanASRParser` when executing ASR, so stateless API replicas without worker responsibilities do not require Qianfan credentials just to pass `files/retain` allowlist checks.

| Variable | Default or requirement | Meaning |
| --- | --- | --- |
| `EXT_VOICE_MEMORY_QIANFAN_API_KEY` | Required when running ASR | API key for the Qianfan `topspeed` adapter. |
| `EXT_VOICE_MEMORY_QIANFAN_BASE_URL` | `https://aip.baidubce.com` | Qianfan HTTPS origin. |
| `EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS` | `3600` (1 hour) | Maximum duration of accepted audio (Qianfan hard limit). Byte size reuses native `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB` (default `100` MB) capped in code at Qianfan's 500 MB limit. |
| `EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS` | `600` | Read timeout for Qianfan `topspeed` (`httpx.Timeout` with `10s` connect, `120s` write, `10s` pool, and `600s` read, well inside `WorkerPoller`'s `3600s` `retain_wall_timeout`). Live PoC measured `9.89s` for a 54-min M4A and `12.57s` for an 88.3 MB WAV, so `600s` provides generous peak-load headroom. |
| `EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS` | `90` | Retention window in days for `_omh_voice_memory.asr_usage` (`0` disables auto-pruning; mirrored in API `retention_days`). |
| `EXT_VOICE_MEMORY_DATABASE_URL` | Hindsight primary PostgreSQL URL | Optional database override for `asr_usage`. |
| `EXT_VOICE_MEMORY_MIGRATION_DATABASE_URL` | Repository migration URL precedence | Optional migration credentials. |

## 4. Audio validation (inside `QianfanASRParser`)

- **Accepted formats**: Pure audio **`wav`** (standard PCM `wav` validated via Python stdlib `wave`, including sample width, non-zero frames, and frame integrity), **`mp3`**, and **`m4a`** (header, non-zero duration, sample rate, and channel count inspected via pure-Python MIT-licensed `tinytag`—zero `ffmpeg` binaries).
- **Rejected formats**: Video containers (`mp4`, `mov`), headerless `pcm`, legacy `amr`, 0-byte/truncated files, and spoofed extensions.
- **Parser vs fallback routing**: `QianfanASRParser.convert()` runs these checks in the worker **before** calling Qianfan (`<= 3600s` and `<= 500 MB`), following standard `FileParser` semantics: non-audio extensions/content (`.pdf`, `.docx`, `.txt`, etc.) raise `UnsupportedFileTypeError`; invalid/oversized/corrupt audio or video containers raise `RuntimeError` (`0` retries, `0` Qianfan quota spent, no `asr_usage` row). Pass `parser="qianfan_asr"` for audio uploads so `convert_with_fallback()` never invokes `markitdown` on failed media.
- **Sample rate / channel policy (PoC-verified)**: Live PoC verified that Qianfan `topspeed` (`rate=16000`) automatically resamples 48 kHz stereo `wav` and `m4a` with full transcript fidelity, so validation accepts non-16 kHz and stereo pure-audio files rather than rejecting them.

## 5. Evolution

| Trigger | Follow-up change |
| --- | --- |
| Upstream merges [`#7197`](https://github.com/hindsightai/hindsight/issues/7197) (Phase 2) | Drop the temporary `hindsight-ext-composite` `MemoryEngine.initialize` / `close` shims and switch to the official upstream `FileParser` SPI. |
| Upstream merges [`#7207`](https://github.com/hindsightai/hindsight/issues/7207) + [`#7208`](https://github.com/hindsightai/hindsight/issues/7208) (Phase 3), or >100 MB recordings exceed RAM limits beforehand | Adopt storage-backed `FileSource` + `speech_url` (`#7207`) and streaming ingress (`#7208`) to unlock 500 MB / 1h uploads end-to-end (or move to a standalone extension-managed queue architecture with `speech_url` if upstream remains buffered/`bytes`-only and >100 MB is required immediately). |
| Long recordings hit Qianfan `topspeed` HTTP timeout | Add `qianfan:file_task` inside `QianfanASRParser` (`llm/voice/create` + `llm/voice/query`) or migrate to durable job polling. |
| Customers need transcoding for non-16 kHz audio or MP4/MOV audio extraction | Add optional worker-side `ffmpeg` preprocessing before calling Qianfan. |
| Add another ASR provider (Whisper, etc.) | Register a second `FileParser` or wrap providers behind an internal `ASRProvider` interface inside the parser. |

## 6. Design review and acceptance

| Principle | Finding |
| --- | --- |
| First principles | Audio-to-text-to-memory is literally Hindsight's native `file_convert_retain` pattern. Implementing Qianfan as a `FileParser` eliminates duplicate queues, job tables, and operation APIs. |
| Occam's razor | Zero custom upload endpoints, zero admin HTTP endpoints/keys, zero new job tables, zero custom `SKIP LOCKED` pollers, zero custom job status APIs; one `QianfanASRParser`, one centralized `_omh_voice_memory.asr_usage` billing table (single-SQL multi-tenant aggregation) with two native-style per-bank query routes, and native `/files/retain` + `/operations` + `retain.completed` webhooks. |
| Extensibility | Upstream `FileParserRegistry` fallback chains let `qianfan_asr` coexist with `markitdown`/`iris` while isolating ASR metering in `asr_usage`. |

Pre-implementation PoC against live Qianfan `topspeed` verified: `Bearer bce-v3/...` + `model="qianfan-asr-v1"`, `smooth_text=0` preserving self-corrections, auto-resampling of 48 kHz stereo `wav`/`m4a`, silent HTTP-200 responses (`result: [""]` without `detailed_result`; `-5000` on empty input), multi-chunk `corpus_no` suffixes (`-0`/`-1`) on long audio, `9.89s` latency on a 54-min M4A (`3,266,550 ms`), and `12.57s` latency on an `88.3 MB` WAV (`117.8 MB` Base64). (`mp3` remains supported via `tinytag` + Qianfan contract; not locally live-tested here due to no local MP3 encoder.)

Acceptance after implementation covers:
- Validation inside `QianfanASRParser.convert()` before calling Qianfan: synchronous `400` on native `/files/retain` when exceeding `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB`; immediate worker `failed` (`0` retries, `0` Qianfan calls, no `asr_usage` row) with `parser="qianfan_asr"` on `mp4`/`mov`/`pcm`/`amr`, truncated WAV, spoofed file, `>3600s`, or `>500 MB`.
- Coexistence in `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown`: valid audio converts via Qianfan while `.pdf`/`.txt` fall through cleanly to `markitdown`.
- Distributed topology verification (`hindsight-api` + dedicated `hindsight-worker` via `omh-bootstrap`): `QianfanASRParser` registered in both processes, API without Qianfan key can still enqueue via `/files/retain`, worker runs ASR, records `asr_usage` with `bank_internal_id` isolation, enqueues `retain`, and triggers `retain.completed` webhook + deletes temporary audio.
- `asr_usage` / `stats` queries (per-bank `/banks/{bank_id}/asr-usage*` with single-tenant `'public'` + multi-tenant `tenant_schema` isolation, `validate_bank_read` / `_refuse_bank_wide_if_scoped` authorization, single-SQL cross-tenant aggregation including deleted banks, 90-day retention, `unknown` on stale `in_progress`), OTel `/metrics` on both API and worker, and Grafana import alongside `hindsight-operations.json`.
