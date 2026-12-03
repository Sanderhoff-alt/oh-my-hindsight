# Voice Memory (`voice_memory`) — Deployment & Operations Guide

> **Audience**: Service operators, platform engineers, and SREs deploying or upgrading Hindsight with the `voice_memory` extension.
> **Related**: [User & Integration Guide](USAGE.md) | [Design Document](DESIGN.md) | [简体中文部署指南](DEPLOYMENT.zh-CN.md)

`voice_memory` registers a `qianfan_asr` file parser in `hindsight-api` / `hindsight-worker` and exposes read-only per-bank ASR usage APIs under `/ext/voice/v1/...`, backed by an extension-owned PostgreSQL ledger (`_omh_voice_memory.asr_usage`) and OpenTelemetry + Grafana observability.

---

## 1. Deployment Prerequisites & Architecture Impact

1. **Extension Activation (`OMH_ENABLED_EXTENSIONS`)**:
   Include `voice_memory` in `OMH_ENABLED_EXTENSIONS` on **every** API and worker container (for example `OMH_ENABLED_EXTENSIONS=voice_memory` or `OMH_ENABLED_EXTENSIONS=pg_bank_sharding,voice_memory`).
   - API processes mount `VoiceMemoryHttpExtension` (`/ext/voice/v1/...`) and register `qianfan_asr` so `HINDSIGHT_API_FILE_PARSER` and `HINDSIGHT_API_FILE_PARSER_ALLOWLIST` accept `qianfan_asr`.
   - Worker processes execute `qianfan_asr` during Stage 1 `file_convert_retain` jobs.
2. **Qianfan Speech Credentials & Egress**:
   - Runtime execution requires `EXT_VOICE_MEMORY_QIANFAN_API_KEY` (BCE v3 Bearer token) and outbound HTTPS egress to `EXT_VOICE_MEMORY_QIANFAN_BASE_URL` (default `https://aip.baidubce.com`).
   - Pure stateless API replicas that only enqueue `/files/retain` jobs and serve `/ext/voice/v1/...` reads can omit `EXT_VOICE_MEMORY_QIANFAN_API_KEY`. Every process that executes ASR (`hindsight-worker`, or `hindsight-api` when `HINDSIGHT_API_WORKER_ENABLED=true`) **must** set it; otherwise ASR tasks fail immediately with `RuntimeError`.
3. **Database State (`_omh_voice_memory.asr_usage`)**:
   - The extension creates and manages schema `_omh_voice_memory` and table `asr_usage` via Alembic automatically during `hindsight-api` startup (`OmhLifecycleBridgeHttpExtension` -> `run_manifest_migrations`) and `omh-worker` startup (`run_with_worker_hooks` for file-parser manifests), or via `hindsight_ext_composite.migrations.run_extension_migrations(...)` in a standalone pre-deploy hook.
   - By default, `_omh_voice_memory` lives in the primary Hindsight database (`HINDSIGHT_API_DATABASE_URL`). You can isolate billing/ledger traffic onto a separate PostgreSQL instance by setting `EXT_VOICE_MEMORY_DATABASE_URL` (and optionally `EXT_VOICE_MEMORY_MIGRATION_DATABASE_URL`).
4. **Control Plane Web UI Hosting**:
   - `has_ui = False`: no extra Control Plane container, build overlay, or Next.js route changes are required in Phase 1. Native Web UI file upload works automatically once the backend API is configured with `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown`.

---

## 2. Configuration & Environment Variables

### Extension Variables

| Variable | Default | Required On | Purpose & Operational Notes |
| --- | --- | --- | --- |
| `OMH_ENABLED_EXTENSIONS` | *(none)* | API + Worker | Must contain `voice_memory` (comma-separated, e.g. `pg_bank_sharding,voice_memory`). |
| `EXT_VOICE_MEMORY_QIANFAN_API_KEY` | *(unset)* | Worker (or inline API) | Bearer credential (`Authorization: Bearer ...`) sent to Qianfan `topspeed` ASR. |
| `EXT_VOICE_MEMORY_QIANFAN_BASE_URL` | `https://aip.baidubce.com` | Worker | Base URL for `/rest/2.0/speech/publiccloudspeech/v1/asr/topspeed`. Override for proxies/staging. |
| `EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS` | `3600` | Worker | Pre-flight audio duration cap in seconds (`>= 1`). Files above this fail locally with zero Qianfan calls. |
| `EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS` | `600.0` | Worker | HTTP read timeout in seconds (`> 0`). Also controls orphan recovery: `deadline_at = started_at + 10s (connect) + 120s (write) + asr_timeout_seconds + 30s (grace)`. |
| `EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS` | `90` | Worker / Ledger | Age threshold in days for lazy batched retention pruning of `_omh_voice_memory.asr_usage` (`>= 0`). Set `0` to disable auto-pruning. |
| `EXT_VOICE_MEMORY_DATABASE_URL` | *(unset)* | API + Worker | Optional dedicated PostgreSQL URL for `_omh_voice_memory`. Takes precedence over `HINDSIGHT_API_DATABASE_URL` / `HINDSIGHT_API_MIGRATION_DATABASE_URL` for extension traffic and migrations. |
| `EXT_VOICE_MEMORY_MIGRATION_DATABASE_URL` | *(unset)* | Migration job | Highest-precedence DB URL used only while running `voice_memory` Alembic migrations. |
| `OMH_SKIP_MIGRATIONS` | `false` | API + Worker replicas | Set `true` to skip extension Alembic runs during replica startup once migrations have already been applied during deployment. |

### Recommended Companion Hindsight Settings

| Variable | Recommended Value | Why It Matters |
| --- | --- | --- |
| `HINDSIGHT_API_FILE_PARSER` | `qianfan_asr,markitdown` | **Required for Web UI & mixed-file uploads.** Ensures `.wav`/`.mp3`/`.m4a` hit `qianfan_asr` first while `.pdf`/`.txt`/`.docx` fall back to `markitdown`. |
| `HINDSIGHT_API_FILE_PARSER_ALLOWLIST` | *(default: all registered)* | Optional comma-separated list limiting which parsers callers may explicitly request via `/files/retain`. Include `qianfan_asr`. |
| `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB` | `100` (or `120` for full 60m WAV) | Native batch upload gate (capped in code at Qianfan's 500 MB ceiling). Remember Base64 payload + JSON encoding temporarily multiplies worker RAM per concurrent file (~2.5x–3.5x file size). |
| `HINDSIGHT_API_FILE_DELETE_AFTER_RETAIN` | `true` | Keeps uploaded audio in `FileStorage` across failed Stage 1 conversions so operators/users can call `retry`; deletes the stored audio immediately after Stage 1 conversion succeeds and queues Stage 2 `retain` (or when the bank is deleted). |
| `HINDSIGHT_API_METRICS_BACKLOG_ENABLED` | `true` | Emits `hindsight_async_operations` gauge so Grafana shows `file_convert_retain` backlog depth and pending counts. |

---

## 3. Process Topology, Sizing & Worker Entrypoint

* **Single-Node (`hindsight-api` with `HINDSIGHT_API_WORKER_ENABLED=true`)**:
  API container loads both `VoiceMemoryHttpExtension` and `QianfanASRParser`. Ensure `EXT_VOICE_MEMORY_QIANFAN_API_KEY` is injected into `hindsight-api`.
* **Distributed API + Worker (`hindsight-worker`)**:
  - Run the dedicated worker container via `/app/omh-bin/hindsight-worker` (which wraps `omh-bootstrap` + `omh-worker`).
  - Why `omh-worker` matters: upstream `hindsight-worker` runs without OMH composite parser registration; `omh-worker` sets up extension `file_parsers` (`qianfan_asr`) before launching the upstream worker loop.
  - Set `HINDSIGHT_API_WORKER_ENABLED=false` on HTTP API pods and configure `OMH_ENABLED_EXTENSIONS=voice_memory` + `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown` on **both** API and worker pods.
* **Memory & Concurrency Sizing**:
  Worker RAM must accommodate `HINDSIGHT_API_WORKER_MAX_SLOTS` concurrent `file_convert_retain` jobs holding raw bytes, Base64 strings, and HTTP request bodies in memory (e.g., for 100 MB–120 MB audio batches, budget at least 400–512 MiB of headroom per concurrent slot in addition to embedding/LLM needs).

---

## 4. Database Migrations, Retention & Observability

### Migrations

Migrations for `_omh_voice_memory` run automatically on startup (unless `OMH_SKIP_MIGRATIONS=true`) in both:
- `hindsight-api` (via `OmhLifecycleBridgeHttpExtension` / `run_manifest_migrations`), and
- `hindsight-worker` running via `/app/omh-bin/hindsight-worker` (`omh-worker` runs `run_manifest_migrations` for manifests declaring `file_parsers`).

If you set `OMH_SKIP_MIGRATIONS=true` on rolling replicas, ensure migrations ran beforehand (for example via an initial API/worker startup without `OMH_SKIP_MIGRATIONS=true` or a script calling `hindsight_ext_composite.migrations.run_extension_migrations(...)`; note that `hindsight-admin run-db-migration` only runs core + `pg_bank_sharding` migrations).

URL resolution precedence for `voice_memory` migrations and runtime reads/writes:
1. `EXT_VOICE_MEMORY_MIGRATION_DATABASE_URL` (migrations only)
2. `EXT_VOICE_MEMORY_DATABASE_URL`
3. `HINDSIGHT_API_MIGRATION_DATABASE_URL` (migrations only, **ignored if `EXT_VOICE_MEMORY_DATABASE_URL` is set**)
4. `HINDSIGHT_API_DATABASE_URL`

### Usage Ledger Retention (`asr_usage`)

* When `EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS > 0` (default `90`), calls to `insert_in_progress`, `list_usage`, and `get_usage_stats` trigger a throttled background delete (`DELETE FROM _omh_voice_memory.asr_usage` in `1000`-row `SKIP LOCKED` batches every `300s`, or `5s` catch-up when a full batch was deleted) removing rows whose `started_at` is older than `now - usage_retention_days`.
* Deleting a memory bank does **not** purge `_omh_voice_memory.asr_usage` rows; rows are partitioned by `(tenant_schema, bank_internal_id)` so billing SQL exports stay intact even if a bank is deleted and recreated with the same `bank_id`.

### Prometheus Metrics & Grafana Dashboard

* Prometheus `/metrics` endpoints on both API and worker processes emit OTel metrics from `voice_memory`:
  - `voice_memory_asr_calls_total` (labels: `provider`, `model`, `format`, `outcome`, `tenant`)
  - `voice_memory_asr_duration_seconds_{bucket,count,sum}` (bucket boundaries `0.5`s to `600`s)
  - `voice_memory_asr_audio_duration_seconds_total`
  - Plus native `hindsight_async_operations{operation_type="file_convert_retain"}` when `HINDSIGHT_API_METRICS_BACKLOG_ENABLED=true`.
* Import [voice-memory.json](../../monitoring/grafana/dashboards/voice-memory.json) into Grafana and scrape both API and worker targets to visualize pending `file_convert_retain` queue depth, ASR success rate, P50/P95 request latency, failure/timeout rates, and processed audio duration (cumulative and per-5m breakdown by format/outcome).

---

## 5. Safely Disabling or Uninstalling

1. Remove `qianfan_asr` from `HINDSIGHT_API_FILE_PARSER` (for example restore `markitdown` only) and `HINDSIGHT_API_FILE_PARSER_ALLOWLIST` if set, then remove `voice_memory` from `OMH_ENABLED_EXTENSIONS` across API and worker workloads.
2. In-flight or newly queued audio jobs pointing explicitly to `parser="qianfan_asr"` will fail fast once workers restart without `voice_memory`; `/ext/voice/v1/...` routes will cease to be mounted.
3. Existing transcripts already retained into Hindsight memories remain intact in Hindsight tables. The ledger schema `_omh_voice_memory` is left untouched for audit/billing history unless you explicitly drop it once no longer needed.
