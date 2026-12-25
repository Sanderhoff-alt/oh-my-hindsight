# `voice-memory`

[简体中文](README.zh-CN.md)

Native `FileParser`-based voice ingestion for Hindsight Memory Banks. Clients upload recordings (`wav`, `mp3`, `m4a`) directly through Hindsight's native `POST /v1/default/banks/{bank_id}/files/retain` endpoint (with `parser="qianfan_asr"` or server default `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown`), track execution via native `/operations` and success-only `retain.completed` webhooks, and search extracted memories through native text `recall`. [Ingestion route](DESIGN.md#ingestion-route)

> **Positioning (Transitional Bridge)**: In the long term, passing audio directly to native multimodal `retain` (`FileContentBlock` with an audio-capable multimodal LLM) is the cleaner, end-to-end direction with zero extension dependency and richer acoustic context. `voice-memory` is a **transitional / pragmatic bridge** for deployments whose primary extraction LLM is text-only, that need multipart uploads for long recordings (up to 500 MB), or that require a dedicated ASR billing ledger. Because all extracted memories are stored in native Hindsight tables, migrating to native multimodal `retain` and uninstalling `voice-memory` later has zero side effects on existing memories.

Phase 1 implements Baidu AI Cloud Qianfan's high-speed ASR (`topspeed`) as `QianfanASRParser`, adds pure-Python audio validation (`wave` + `tinytag`), records an authoritative centralized billing/reconciliation ledger in PostgreSQL (`_omh_voice_memory.asr_usage` with 90-day retention and `tenant_schema` / `bank_internal_id` isolation), exposes native-style per-bank query endpoints (`GET /ext/voice/v1/banks/{bank_id}/asr-usage` and `/stats`), and ships OTel metrics + a standalone Grafana dashboard. [ASR usage ledger](DESIGN.md#asr-usage-ledger--billing-query-apis)

Integration extends `hindsight-ext-composite` (`ExtensionPackageManifest.file_parsers` + `omh-worker`) alongside `VoiceMemoryHttpExtension` (`id="voice_memory"`), registering `qianfan_asr` and running `_omh_voice_memory` migrations safely in both `hindsight-api` and standalone `hindsight-worker` without modifying `upstream/hindsight/`. [Extension integration](DESIGN.md#3-extension-integration--zero-upstream-edits-wiring)

```text
voice-memory/
  README.md
  README.zh-CN.md
  DEPLOYMENT.md
  DEPLOYMENT.zh-CN.md
  USAGE.md
  USAGE.zh-CN.md
  DESIGN.md
  DESIGN.zh-CN.md
  pyproject.toml
  src/voice_memory/
    __init__.py
    audio.py
    config.py
    http_extension.py
    manifest.py
    metrics.py
    models.py
    parser.py
    repository.py
    migrations/
  tests/
```

## Deployment configuration

Enable `voice_memory` in `OMH_ENABLED_EXTENSIONS` on both API and worker workloads, supply `EXT_VOICE_MEMORY_QIANFAN_API_KEY` wherever ASR runs (`hindsight-api` with `HINDSIGHT_API_WORKER_ENABLED=true`, or dedicated `hindsight-worker` via `omh-worker`), and set `HINDSIGHT_API_METRICS_BACKLOG_ENABLED=true` if scraping `hindsight_async_operations` queue panels. Audio size limits reuse native `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB` (default `100` MB), capped in code at Qianfan's 500 MB ceiling. [Environment variables](DESIGN.md#environment-variables)

Phase 1 includes a standalone Grafana dashboard (`monitoring/grafana/dashboards/voice-memory.json` inside this extension package) covering `file_convert_retain` backlog metrics and ASR latency/outcome/duration panels scraped from both API and worker `/metrics` endpoints.

## Documentation

- [Deployment & Operations Guide (English)](DEPLOYMENT.md) | [部署与运维指南 (简体中文)](DEPLOYMENT.zh-CN.md)
- [User & Integration Guide (English)](USAGE.md) | [用户与接入使用指南 (简体中文)](USAGE.zh-CN.md)
- [Backend design (English)](DESIGN.md) | [后端设计（简体中文）](DESIGN.zh-CN.md)
