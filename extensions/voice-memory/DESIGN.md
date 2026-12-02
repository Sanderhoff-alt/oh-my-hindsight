# `voice-memory` backend design

[简体中文](DESIGN.zh-CN.md)

Design draft for the repository's pinned Hindsight `v1.3.0` baseline (`937886199e0e3443f41f4d8180a16b12cc95c547`).

## 1. Goal

Customers upload a recording for Hindsight to extract memories. Agents search the same Memory Bank through native text `recall`, using the conversation to formulate the query and set filters where needed. Phase 1 validates this workflow with real customer calls. [Native recall](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/recall.mdx)

The upload path is **fully asynchronous**: the HTTP route validates caller permissions and the audio upload, streams the recording into durable temporary storage (`FileStorage`), persists a voice job, and returns `202 Accepted` immediately. Background workers run ASR, record ASR usage, hand the transcript off to native asynchronous `retain`, and delete the temporary audio object.

Phase 1 implements Baidu AI Cloud Qianfan's high-speed audio file transcription model (`topspeed`) inside the worker, reuses Hindsight's `FileStorage` backends (`s3` / `gcs` / `azure` / `native` PostgreSQL), and ships per-Bank job/usage APIs, OpenTelemetry metrics, and a Grafana dashboard. API routes follow `hindsight-api`, while background ASR execution follows the worker role regardless of single-node or distributed deployment topology.

## 2. HTTP contract

All voice endpoints resolve Bank aliases, follow Hindsight's `Authorization` contract, and attribute failures or attempts to an existing Memory Bank. Provision new Banks through Hindsight's native Bank API. [Native Bank creation](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/memory-banks.mdx)

### Voice retain (`POST`)

`POST /ext/voice/v1/banks/{bank_id}/retain` accepts `multipart/form-data` with one required, nonempty `audio` file and rejects unknown or duplicate form fields. Because the pipeline is always asynchronous, there is no `async` form parameter; an accepted request always returns `202 Accepted`.

| Optional form field | Meaning |
| --- | --- |
| `context` | Source or situation, such as `Customer support call`. Maps to native `items[0].context`. |
| `timestamp` | When the audio was recorded, as an ISO 8601 date-time with `Z` or an explicit UTC offset. Validated before queueing and mapped to `items[0].timestamp`. Omission uses Hindsight's default ingestion time. |
| `document_id` | A nonblank, stable recording ID unique within the Bank, such as `call:8472`. Maps to native `items[0].document_id`. Hindsight generates an ID when omitted. |
| `tags` | One multipart text field containing a JSON array of nonblank strings, such as `["account:42","channel:phone"]`. Maps to native `items[0].tags`. Omission or `[]` supplies no caller tags. |

The extension validates form fields, caller write permissions, and tag scopes at upload time before storing the audio or creating a job. After ASR finishes in the background, the transcript is placed in native `items[0].content`. One recording maps to one item and can yield multiple memories. Reuse the same `document_id` in the same Bank to replace a recording's document and memories, waiting for the previous job to complete when update order matters. Each accepted upload creates a new voice job and ASR attempt. [Native retain fields](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/retain.mdx) · [Native retain write checks](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L3890)

`202` response body (`application/json`):

```json
{
  "job_id": "8c8b6e18-4f6c-4a62-8c7b-39e7c0a3d112",
  "bank_id": "canonical-bank-id",
  "status": "queued"
}
```

`202` means **the recording has been durably staged and the voice job has been committed to PostgreSQL**. Client disconnects after `202` never abort transcription or memory extraction.

### Job status (`GET`)

`GET /ext/voice/v1/banks/{bank_id}/jobs/{job_id}` lets callers track the entire workflow through a single ID. It applies the same tenant authentication, Bank read authorization, and tag-scope restriction as native `operations` and `llm-requests`. [Native operations API](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/operations.mdx)

| `status` | Meaning |
| --- | --- |
| `queued` | Recording staged in `FileStorage`; job waiting for a worker claim. |
| `transcribing` | Worker claimed the job and is running ASR. |
| `retaining` | ASR returned usable text and handed it off to native `submit_async_retain`; `retain_operation_id` is populated and native operation status is aggregated in the response. |
| `completed` | Native retain operation completed (`status` from Hindsight's `async_operations` is `completed`). |
| `failed` | Job failed during ASR (`no_usable_transcript`, `transcription_failed`, `transcription_timeout`, or `unknown` after lease expiry) or native retain failed; `error_code`, `error_message`, and nullable `asr_request_id` / `retain_operation_id` are returned. |

Each job response returns `job_id`, canonical `bank_id`, `status`, `created_at`, nullable `started_at` and `finished_at`, nullable `asr_request_id` (matching the `asr-usage` row), nullable `retain_operation_id`, nullable `native_operation` (live summary of the linked native operation once handed off), and nullable `error` (`{"code": "...", "message": "..."}`). Jobs carry no audio bytes, transcripts, or credentials.

### Qianfan calls and transcript extraction

In the background worker, call `POST /rest/2.0/speech/publiccloudspeech/v1/asr/topspeed` at the configured Qianfan origin. Authenticate with the deployment's API key as a Bearer credential and send `model=qianfan-asr-v1`, `rate=16000`, `format` (auto-detected from the validated audio container: `"wav"`, `"mp3"`, or `"m4a"`), an extension-generated `cuid` (within Qianfan's length bound), `enable_detail=1`, `enable_subtitle=0`, `smooth_text=0`, and `filter_sensitive=0`. [High-speed API](https://cloud.baidu.com/doc/qianfan-api/s/Tmwkh4e2e) · [API key authentication](https://cloud.baidu.com/doc/AI_REFERENCE/s/Hm5us339w)

- **Prefer `speech_url` when `FileStorage` provides public presigned URLs** (`s3`, `gcs`, `azure`, or a custom `FileStorage` extension supporting public signed URLs). Issue a short-lived presigned GET URL sized to the ASR timeout plus a small margin, within Qianfan's 2,048-byte URL limit, and never emit Base64 in memory.
- **Fall back to Base64 `speech` only when `FileStorage` is `native` (PostgreSQL)** or when `EXT_VOICE_MEMORY_USE_PRESIGNED_URL=false` (for private/air-gapped object stores unreachable from Qianfan's public cloud).

Follow the current parameter table for `model` (`curl` examples on the Qianfan doc page still show legacy `dev_pid`). Confirm live response shapes, `format` handling, non-16kHz/stereo `mp3`/`m4a` acceptance, and presigned URL fetching against a real Qianfan account before implementing the adapter.

1. After HTTP success and `error_code == 0`, prefer usable full text in `result[0]`.
2. If full text is missing or empty, take `res[0]` from each usable entry in `detailed_result`. Stable-sort sentences by `begin_time` when every retained sentence has a valid value; otherwise preserve response order. Keep punctuation and join with newlines. Pass one transcript to native `submit_async_retain`.
3. A successful response without usable full text or sentence details maps to `no_usable_transcript`. HTTP failures, provider errors, or malformed transcript fields map to `transcription_failed`. Expiry of the ASR client timeout maps to `transcription_timeout`.

### Errors

HTTP upload / query errors use `{"detail":{"code":"…","message":"…"}}` and preserve native status codes and error semantics for authentication, prechecks, Bank type checks, and tag/write denials (with headers such as `Retry-After`).

| Condition | HTTP or Job Stage | Extension error code |
| --- | --- | --- |
| Malformed multipart request | Upload (`400`) | `invalid_multipart` |
| Unsupported request media type or audio format | Upload (`415`) | `unsupported_media_type` |
| Audio exceeds `EXT_VOICE_MEMORY_MAX_AUDIO_BYTES` (default 500 MB) or `native` Base64 fallback cap | Upload (`413`) | `audio_too_large` |
| Missing, empty, or truncated audio, unknown or duplicate field, or invalid form field value | Upload (`422`) | `invalid_voice_request` |
| Audio exceeds `EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS` (default 3600s) | Upload (`422`) | `audio_too_long` |
| Upload stream stalls beyond the idle read timeout | Upload (`408`) | `upload_timeout` |
| Upload concurrency slots occupied (`EXT_VOICE_MEMORY_MAX_UPLOAD_IN_FLIGHT`) | Upload (`503`) | `voice_busy` |
| Usage/job database unavailable at enqueue or query time | Upload / Read (`503`) | `voice_storage_unavailable` |
| Temporary `FileStorage` unavailable during staging | Upload (`503`) | `voice_staging_unavailable` |
| No usable transcript, such as silence | Job (`failed`) | `no_usable_transcript` |
| ASR call fails or returns an invalid response | Job (`failed`) | `transcription_failed` |
| Worker ASR HTTP call exceeds `EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS` | Job (`failed`) | `transcription_timeout` |
| Worker crashes or loses lease after submitting to ASR | Job (`failed`) | `transcription_outcome_unknown` |
| Downstream native `submit_async_retain` or execution fails | Job (`failed`) | `retain_failed` |

### ASR usage APIs

Both endpoints return JSON, resolve Bank aliases, and apply the same tenant authentication, Bank read authorization, and tag-scope restriction as native `llm-requests`. Missing Banks return `404`; tag-restricted callers receive `403` for Bank-wide reads. Responses identify the canonical `bank_id` and effective `retention_days`. Native LLM usage remains available through Hindsight's `llm-requests` and `llm-requests/stats`. [Native usage authorization](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L14787)

| Route | Result |
| --- | --- |
| `GET /ext/voice/v1/banks/{bank_id}/asr-usage` | One row per transcription attempt, newest first, ordered by `started_at` and `id`. Query by `id` (or `job_id`) to look up a specific attempt within the retention period. Supports `limit` (default `50`, max `500`) and opaque `cursor` (`next_cursor`). |
| `GET /ext/voice/v1/banks/{bank_id}/asr-usage/stats` | `totals` for the requested window and `buckets` by UTC day (including empty days within retention): `attempts`, `status_counts`, `input_audio_ms`, `provider_audio_ms`, and `provider_duration_count`. `provider_audio_ms` is `null` when no attempt reported a duration. |

Both endpoints filter by `provider`, `model`, and `status`, and accept ISO 8601 `start_date` (inclusive) / `end_date` (exclusive) with explicit offsets (default last 7 days, max 31 days), bucketing by `started_at`. Each item includes `id`, `job_id`, `provider`, `model`, `status`, `started_at`, nullable `finished_at` and `asr_latency_ms`, `input_audio_ms`, nullable `provider_audio_ms`, and nullable `provider_request_id` (`corpus_no`) and `error_code`. Usage records carry operational metadata only—no audio, transcript, prompt, filenames, URLs, or credentials.

## 3. Extension integration & topology

`voice-memory` separates **API ingress/query** from **background ASR execution** so both single-node all-in-one deployments (`HINDSIGHT_API_WORKER_ENABLED=true`) and distributed API + dedicated `hindsight-worker` deployments (`HINDSIGHT_API_WORKER_ENABLED=false`) work without introducing a third standalone service.

```mermaid
flowchart LR
    Client["Client with caller credentials"] -->|1. Upload audio| API["hindsight-api (HttpExtension)"]
    API -->|Auth, precheck & tag/write checks| Validator["Tenant & OperationValidator"]
    API -->|2. Stream audio| Store[("Hindsight FileStorage (S3 / PG)")]
    API -->|3. Insert queued job & 202 job_id| DB[("Shared PostgreSQL")]
    Client -->|Poll job status / usage| API
    Worker["Worker runtime (API if WORKER_ENABLED=true, else hindsight-worker)"] -->|4. Claim job SKIP LOCKED| DB
    Worker -->|5a. Presigned speech_url or retrieve bytes| Store
    Worker -->|5b. Transcribe & record asr-usage| ASR["Qianfan topspeed"]
    Worker -->|6. submit_async_retain & delete temp audio| DB
    Poller["Native WorkerPoller"] -->|7. Extract & store memories| DB
```

### API vs Worker split (`hindsight-ext-composite` worker bridge)

1. **API responsibilities (`HttpExtension`)**: Register one `HttpExtension` (`id="voice_memory"`, `has_ui=False`) mounted under `/ext/voice/v1/banks/{bank_id}`. Runs in `hindsight-api` only. Handles `POST /retain`, `GET /jobs/{job_id}`, `GET /asr-usage`, and `GET /asr-usage/stats`.
2. **Worker responsibilities (`worker_runner` via `hindsight-ext-composite`)**: Upstream `hindsight-worker` (`hindsight_api/worker/main.py`) loads `TenantExtension`, `OperationValidatorExtension`, and `MemoryEngine`, but does not load `HttpExtension`. To let extension background tasks follow the worker role without modifying `upstream/hindsight/`:
   - Extend `ExtensionPackageManifest` in `hindsight-ext-composite` with an optional `worker_runner` entry point (an async lifecycle hook receiving the active `MemoryEngine` and shutdown signal).
   - When `HINDSIGHT_API_WORKER_ENABLED=true` (all-in-one API), `OmhLifecycleBridgeHttpExtension` starts and drains declared `worker_runner` tasks alongside API startup/shutdown.
   - When running dedicated `hindsight-worker` via `docker/omh-bin/hindsight-worker` (`omh-bootstrap`), the worker wrapper starts and gracefully drains declared `worker_runner` tasks inside the `hindsight-worker` process alongside `MemoryEngine` and `WorkerPoller` (while `HINDSIGHT_API_WORKER_ENABLED=false` API replicas do not run them). [Extension package registration](../../docs/extension-composition.md)

### Security, prechecks, and handoff to native `retain`

- **Never persist caller tokens or API keys in PostgreSQL.** JWTs and bearer tokens can expire before background ASR runs and must not be stored at rest.
- **Authorize at upload time, just like native `files/retain`.** In `POST /retain`, using the caller's live `RequestContext`, resolve tenant schema, run `precheck` (`RETAIN`), verify the Bank exists, and run native write & tag-scope checks (equivalent to `MemoryEngine._check_retain_writes`) **before** storing audio or queueing the job. [Native file retain pre-checks](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L24495)
- **Background handoff via `MemoryEngine.submit_async_retain`**:
  - Inside the worker, set `_current_schema` to the job's stored `tenant_schema`, construct `RequestContext(internal=True, user_initiated=True, tenant_id=job.tenant_id, api_key_id=job.api_key_id)`, and call `memory.submit_async_retain(...)` directly on the worker's `MemoryEngine`.
  - Upstream `submit_async_retain` skips `TenantExtension.authenticate` and `_tag_scope` when `internal=True` (relying on the upload-time scope check), still invokes `OperationValidator.validate_retain` for bank/credit/quota enforcement, and atomically inserts parent/child rows into `async_operations` even when `memory._task_backend` is `WorkerTaskBackend`. On the very next poll cycle, native `WorkerPoller` picks up the text operation for LLM extraction. [Native `internal` auth & tag scope](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L4108) · [Native transactional enqueue](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L24169) · [`WorkerTaskBackend`](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/task_backend.py#L126)

### Storage, PostgreSQL tables, and ASR usage tracking

- **Reuse Hindsight `FileStorage` (zero upstream changes).** Access `memory._file_storage` (or construct via `hindsight_api.engine.storage.create_file_storage`). Store temporary recordings under `f"{bank_storage_prefix(bank_id, schema=tenant_schema)}voice/{job_id}.{ext}"`. Deleting a Bank via native `delete_bank` sweeps `bank_storage_prefix(bank_id)` automatically, while clearing memories preserves in-flight `voice/` jobs. [Native `FileStorage`](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/storage/__init__.py#L43) · [Native Bank prefix cleanup](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L12805)
- **Temporary staging lifecycle.** Delete `storage_key` immediately after `submit_async_retain` confirms enqueueing (or when a job reaches terminal `failed`). Configure an object-store lifecycle expiration rule (e.g., 1–7 days) on the staging prefix as crash fallback, and let a bounded worker sweep prune expired/orphaned keys for dead jobs.
- **Two tables in an extension-owned PostgreSQL schema** (managed via `ExtensionPackageManifest` isolated Alembic migrations, with `banks.internal_id` isolation so recreating a Bank with the same name never leaks old jobs or usage):
  1. `voice_jobs`: `job_id` (PK), `tenant_schema`, `bank_id`, `bank_internal_id`, `tenant_id`, `api_key_id`, `status`, `storage_key`, `audio_format`, `input_audio_ms`, `input_audio_bytes`, `context`, `recorded_at` (`timestamp`), `document_id`, `tags`, `lease_owner`, `lease_expires_at`, `asr_request_id`, `retain_operation_id`, `error_code`, `error_message`, timestamps. Index on `(status, lease_expires_at, created_at)` for `FOR UPDATE SKIP LOCKED` claiming and `(tenant_schema, bank_id, bank_internal_id, created_at)` for lookup.
  2. `asr_usage`: one row per ASR provider submission (`id`, `job_id`, `tenant_schema`, `bank_id`, `bank_internal_id`, `provider`, `model`, `status`, `started_at`, `finished_at`, `deadline_at`, `asr_latency_ms`, `input_audio_ms`, `provider_audio_ms`, `provider_request_id`, `error_code`), indexed on `(tenant_schema, bank_id, bank_internal_id, started_at, id)` with 90-day retention pruning in bounded batches.
- **No silent ASR re-billing.** Commit the `asr_usage` `in_progress` row (with `deadline_at`) immediately before calling Qianfan `topspeed`. Because `topspeed` has no `task_id` to resume polling, if a worker crashes or loses its lease after submission, a sweeper marks the stale `in_progress` attempt `unknown` once `deadline_at` passes and transitions the job to `failed` (`transcription_outcome_unknown`) rather than automatically re-submitting to ASR.
- **OpenTelemetry metrics & Grafana dashboard.** Register `voice_memory` counters and histograms on Hindsight's existing OpenTelemetry meter provider (`HttpExtension` emits upload/API metrics on the API `/metrics` endpoint; `worker_runner` emits ASR/job metrics on the worker `/metrics` endpoint). Ship `monitoring/grafana/dashboards/voice-memory.json` with Phase 1. [Meter provider setup](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/metrics.py#L208) · [Worker metrics endpoint](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/worker/main.py#L149)

### Environment variables

Add `voice_memory` to `OMH_ENABLED_EXTENSIONS` on both API and worker workloads. Validate `EXT_VOICE_MEMORY_QIANFAN_API_KEY` inside the worker runner initialization (not in manifest `required_envs` when separated from API, so stateless API replicas do not require ASR credentials).

| Variable | Default or requirement | Scope & Meaning |
| --- | --- | --- |
| `EXT_VOICE_MEMORY_QIANFAN_API_KEY` | Required on worker runtime | API key for the Qianfan adapter. |
| `EXT_VOICE_MEMORY_QIANFAN_BASE_URL` | `https://aip.baidubce.com` | Qianfan HTTPS origin. Override to use a trusted reverse proxy. |
| `EXT_VOICE_MEMORY_USE_PRESIGNED_URL` | `auto` (`true` for S3/GCS/Azure, `false` for `native`) | Send `speech_url` when `FileStorage` yields public presigned URLs; `false` forces `retrieve()` + Base64 `speech`. |
| `EXT_VOICE_MEMORY_PRESIGNED_URL_TTL_SECONDS` | `600` | Presigned URL validity passed to `get_download_url()` (covers ASR timeout + margin). |
| `EXT_VOICE_MEMORY_MAX_AUDIO_BYTES` | `524288000` (500 MB) | Aligns with Qianfan's published 500 MB file ceiling. |
| `EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS` | `3600` (1 hour) | Aligns with Qianfan's published 1-hour duration ceiling. |
| `EXT_VOICE_MEMORY_BASE64_MAX_BYTES` | `33554432` (32 MiB) | Safety cap enforced when falling back to Base64 `speech` (`native` PG or `USE_PRESIGNED_URL=false`), preventing Worker OOM. |
| `EXT_VOICE_MEMORY_UPLOAD_IDLE_TIMEOUT_SECONDS` | `30` | Maximum idle gap between upload stream chunks on API ingress. |
| `EXT_VOICE_MEMORY_MAX_UPLOAD_IN_FLIGHT` | `16` | Maximum concurrent upload streams per API process. |
| `EXT_VOICE_MEMORY_WORKER_CONCURRENCY` | `4` | Maximum concurrent ASR jobs per worker process. |
| `EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS` | `300` | Wall-clock timeout for the `topspeed` HTTP call (with `10s` connect timeout); calibrated from PoC latency on max recording length. |
| `EXT_VOICE_MEMORY_JOB_LEASE_SECONDS` | `360` | Worker lease duration (`> ASR_TIMEOUT_SECONDS` + handoff margin). |
| `EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS` | `90` | Retention window in days for `asr_usage` and terminal `voice_jobs` metadata. |
| `EXT_VOICE_MEMORY_DATABASE_URL` | Hindsight's resolved primary PostgreSQL URL | Optional database override for extension tables (must match across API and worker). |
| `EXT_VOICE_MEMORY_MIGRATION_DATABASE_URL` | Repository migration URL precedence | Optional migration credentials. |

> [!NOTE]
> Supporting the full 500 MB / 1-hour ceiling in production requires a publicly reachable object-store `FileStorage` (`s3` / `gcs` / `azure` / BOS) so audio streams straight to storage and Qianfan fetches via `speech_url`. When running with default `native` PostgreSQL `FileStorage`, Base64 expansion in Worker memory is bounded by `EXT_VOICE_MEMORY_BASE64_MAX_BYTES`.

## 4. Audio validation and temporary staging

- **Supported audio formats (`wav`, `mp3`, `m4a`)**: Accept pure audio uploads in **WAV** (PCM), **MP3**, and **M4A** (AAC), auto-sniffed from file headers without exposing `format`, `rate`, or `channel` form parameters to callers. Reject video containers (`mp4`, `mov`), headerless `pcm`, and legacy `amr` with `415 unsupported_media_type`.
- **Zero-FFmpeg validation & duration checks**: Stream the upload to a request-scoped temporary file (or `SpooledTemporaryFile`), counting bytes on arrival (including requests without `Content-Length`) against `EXT_VOICE_MEMORY_MAX_AUDIO_BYTES` (and `EXT_VOICE_MEMORY_BASE64_MAX_BYTES` when `USE_PRESIGNED_URL` resolves to `false`), before calling `FileStorage.store_stream(...)`. Validate PCM WAV (`16 kHz`, mono, `16-bit`, frame integrity) via Python's standard library `wave` module, and inspect `mp3` / `m4a` headers, duration (`<= EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS`), sample rate, and channel count via a pure-Python MIT-licensed metadata reader (`tinytag`) without bundling `ffmpeg`. [Python `wave`](https://docs.python.org/3.11/library/wave.html)
- **Sample rate / channel policy (PoC-gated)**: Qianfan `topspeed` takes `rate=16000`. Verify during the pre-implementation PoC whether Qianfan accepts and resamples 44.1/48 kHz or stereo `mp3`/`m4a` uploads under `rate=16000`. If Qianfan rejects them, reject non-16 kHz / multi-channel uploads at ingress (`422`) rather than adding server-side `ffmpeg` transcoding in Phase 1.
- **Local upload files**: Keep temporary upload files strictly request-scoped (`tempfile` in `TMPDIR`), never derived from client filenames, and always close/delete them before returning `202` or error responses. [Python `tempfile`](https://docs.python.org/3.11/library/tempfile.html#tempfile.mkstemp)

## 5. Evolution

| Trigger | Follow-up change |
| --- | --- |
| Long recordings hit Qianfan `topspeed` server-side HTTP timeout, or customers want crash-resumable ASR polling | Add `qianfan:file_task` inside `ASRProvider` (`llm/voice/create` + `llm/voice/query`), persisting `provider_task_id` on `voice_jobs` so a restarting worker resumes polling without re-billing. HTTP contract, `FileStorage`, and `voice_jobs` stay unchanged. [Qianfan task submission](https://cloud.baidu.com/doc/qianfan-api/s/Bmwkckst9) · [Qianfan task results](https://cloud.baidu.com/doc/qianfan-api/s/cmwkdlwl4) |
| Customers use Baidu BOS and `obstore` S3 presigned URLs show signature compatibility issues | Register a BOS `FileStorage` backend via upstream `HINDSIGHT_API_FILE_STORAGE_EXTENSION` or an extension-scoped storage adapter; no upstream core edits required. |
| Customers need transcoding for non-16 kHz/stereo audio or additional containers (OGG / extracting audio from MP4/MOV) | Add an explicit worker-side transcoding/extraction step (e.g., `ffmpeg`) or expand header parsers while preserving the async job contract. |
| Add another cloud service or self-hosted ASR | Implement `ASRProvider` (accepting `FileStorage` + `storage_key` + timeout budget) and add a provider selector. |
| A client has only audio and needs to query Memory Bank directly | Evaluate a separate short-audio recall/reflect endpoint that returns the recognized transcript alongside results and exposes native filters. |
| Customers need playback or reprocessing | Disable immediate `storage_key` deletion after retain handoff, link retained objects to `document_id`, enforce retention/access rules, and add an authorized playback route. |
| Customers need a combined model usage report | Combine `asr-usage` and native `llm-requests` / `ModelCallExtension` telemetry by tenant, Bank, and time window in their respective units. |

## 6. Design review and acceptance

| Principle | Finding |
| --- | --- |
| First principles | Audio ingestion is an async ETL pipeline like `/files/retain`: durable staging on upload, immediate `202`, background ASR + native enqueue, and cleanup on completion. Agents issue contextual text queries via native `recall`. |
| Occam's razor | Reuse Hindsight's `FileStorage`, native `MemoryEngine.submit_async_retain`, and `hindsight-worker` via `hindsight-ext-composite`; one Qianfan `topspeed` adapter in Phase 1; accept mainstream pure audio (`wav`/`mp3`/`m4a`) with pure-Python header checks (`wave` + `tinytag`), no `ffmpeg`, no voice `recall`, no duplicate `voice-memory-worker` service. |
| Extensibility | `ASRProvider`, `FileStorage`, and `worker_runner` isolate provider wire formats (`file_task`, Whisper), storage backends, and topologies behind stable contracts. |

Before implementation, run a small proof of concept with a real Qianfan key and representative customer recordings (`wav`, `mp3`, and `m4a`, including 15–60 minute recordings via `speech_url` against target object storage and 44.1/48 kHz stereo `mp3`/`m4a` samples under `rate=16000`) to confirm `topspeed` HTTP stability, P95/P99 latency, resampling behavior, and presigned URL fetching.

Acceptance after implementation covers:

- Upload historical calls (`wav`, `mp3`, and `m4a`, including corrections and relative dates) with `context`, `timestamp`, `document_id`, and `tags`; receive `202` + `job_id`, disconnect immediately, track `GET /jobs/{job_id}` through `queued -> transcribing -> retaining -> completed`, and verify memories via native text `recall`.
- Verify server-side format sniffing and validation before staging: reject video containers (`mp4`, `mov`), headerless `pcm`, `amr`, truncated WAV/MP3/M4A files, >500 MB uploads without `Content-Length`, and >3600s recordings.
- Verify upload-time auth, `precheck`, Bank alias resolution, write/tag-scope enforcement (blocking unauthorized writes before `FileStorage` upload or job creation), and background `submit_async_retain` execution without persisting caller Bearer tokens.
- Verify both deployment topologies (`HINDSIGHT_API_WORKER_ENABLED=true` all-in-one API, and `HINDSIGHT_API_WORKER_ENABLED=false` API replicas without Qianfan credentials + dedicated `hindsight-worker` pods running `worker_runner` via `omh-bootstrap`).
- Verify `FileStorage` reuse under both `s3` (streaming `store_stream` + `speech_url` up to 500 MB / 1h) and `native` PG (4 MiB chunked stream + Base64 fallback + `BASE64_MAX_BYTES` cap), automatic `storage_key` deletion after handoff/failure, and native `delete_bank` prefix cleanup.
- Verify worker lease expiry / crash recovery marks in-flight ASR attempts as `unknown` and fails the job (`transcription_outcome_unknown`) without silent ASR re-billing.
- Verify `asr-usage` and `/stats` filtering, retention, `bank_internal_id` isolation across same-name Bank recreation, OpenTelemetry `/metrics` on both API and worker processes, and the Grafana dashboard.

## 7. Core references

### Baidu AI Cloud Qianfan

- [High-speed audio file transcription model](https://cloud.baidu.com/doc/qianfan-api/s/Tmwkh4e2e)
- [Baidu AI Cloud API key authentication](https://cloud.baidu.com/doc/AI_REFERENCE/s/Hm5us339w)

### Hindsight v1.3.0 & oh-my-hindsight

- [Native `FileStorage` backends (`storage/`)](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/storage/__init__.py)
- [Native `/files/retain` pre-checks & async handoff](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L24463)
- [Native `submit_async_retain` & `internal` context](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/engine/memory_engine.py#L24169)
- [Native `hindsight-worker` entrypoint](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-api-slim/hindsight_api/worker/main.py#L342)
- [Native retain](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/retain.mdx) · [Native recall](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/recall.mdx) · [Operations API](https://github.com/hindsightai/hindsight/blob/937886199e0e3443f41f4d8180a16b12cc95c547/hindsight-docs/versioned_docs/version-1.3/developer/api/operations.mdx)
- [oh-my-hindsight extension package registration](../../docs/extension-composition.md)
