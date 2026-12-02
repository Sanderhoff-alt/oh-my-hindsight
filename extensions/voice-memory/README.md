# `voice-memory`

[简体中文](README.zh-CN.md)

Fully asynchronous voice ingestion for Hindsight Memory Banks. Clients upload a recording to `POST /ext/voice/v1/banks/{bank_id}/retain`, receive `202 Accepted` with a `job_id` immediately, and track progress through `GET /ext/voice/v1/banks/{bank_id}/jobs/{job_id}`. Background workers transcribe the audio, hand the transcript to native asynchronous `retain`, and delete the temporary audio object. Agents search the resulting memories through native text `recall`.

When importing historical recordings, pass the actual recording time as `timestamp`. Supply `document_id` to identify the recording when replacing its memories, and `tags` for native visibility scoping. [Retain form fields](DESIGN.md#voice-retain-post)

Phase 1 uses Baidu AI Cloud Qianfan's high-speed audio file transcription model (`topspeed`) inside the worker, reuses Hindsight's `FileStorage` (`s3` / `gcs` / `azure` via presigned `speech_url`, or `native` PostgreSQL fallback via Base64), and includes per-Bank ASR usage history, operational metrics, and a Grafana dashboard. [ASR usage APIs](DESIGN.md#asr-usage-apis)

The extension is in the design phase. The Python package namespace is in place for implementation. The planned integration registers an `HttpExtension` (`id="voice_memory"`) for ingress/status APIs and a `worker_runner` via `hindsight-ext-composite` so ASR execution follows the worker role in both single-node and distributed topologies.

```text
voice-memory/
  README.md
  README.zh-CN.md
  DESIGN.md
  DESIGN.zh-CN.md
  src/voice_memory/__init__.py
```

Add `pyproject.toml` and the manifest once the first working routes and behavior tests are ready. The repository's build and CI automatically discover extension directories that contain `pyproject.toml`.

## Deployment configuration

Enable `voice_memory` in `OMH_ENABLED_EXTENSIONS` on both API and worker workloads, and supply `EXT_VOICE_MEMORY_QIANFAN_API_KEY` on the worker runtime (the same API process when `HINDSIGHT_API_WORKER_ENABLED=true`, or dedicated `hindsight-worker` pods when separated). Use an object-store `FileStorage` (`s3` / `gcs` / `azure`) for production recordings up to Qianfan's 500 MB / 1-hour limit. [Environment variables](DESIGN.md#environment-variables)

Phase 1 includes an importable Grafana dashboard for ASR operations, scraping metrics from both API and worker `/metrics` endpoints.

## Documentation

- [Backend design (English)](DESIGN.md)
- [后端设计（简体中文）](DESIGN.zh-CN.md)
