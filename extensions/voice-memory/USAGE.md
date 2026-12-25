# Voice Memory (`voice_memory`) — User & Integration Guide

> **Audience**: Application developers, SDK integrators, and Control Plane Web UI users ingesting audio files or querying ASR usage records.
> **Related**: [Deployment & Operations Guide](DEPLOYMENT.md) | [Design Document](DESIGN.md) | [简体中文使用指南](USAGE.zh-CN.md)

`voice_memory` integrates directly into Hindsight's asynchronous file-retention pipeline (`POST /v1/default/banks/{bank_id}/files/retain`) and adds per-bank ASR ledger endpoints under `/ext/voice/v1/...`.

---

## 1. Key Takeaways

* **Supported audio inputs**: Pure-audio `.wav` (uncompressed PCM), `.mp3`, and `.m4a` (`M4A ` / `M4B ` pure-audio containers without video tracks). Sample rates outside 16 kHz and stereo/multi-channel audio are accepted directly.
* **Rejected early at zero quota cost**: Empty files, spoofed extensions, corrupt audio, files exceeding `EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS` (default `3600`s) or 500 MB (further bounded by `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB`), and unsupported media containers/codecs (`.mp4`, `.mov`, `.pcm`, `.amr`, `.ogg`, `.flac`, `.aac`, `.wma`, `.webm`, `.mkv`, etc.) fail immediately before calling Qianfan.
* **Mixed document fallback**: Non-audio documents (`.pdf`, `.docx`, `.txt`, etc.) yield `UnsupportedFileTypeError` so ordered fallback chains such as `qianfan_asr,markitdown` pass them through to `markitdown`.
* **Web UI works natively (with one server config rule)**: Hindsight Control Plane Web UI upload modal lets users pick `.wav`/`.mp3`/`.m4a` files right away, **without** showing a parser dropdown — so the backend must configure `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown`.
* **Transitional bridge vs. native multimodal `retain`**: If your deployment already uses an audio-capable multimodal LLM for extraction and handles short clips, standard multimodal `retain` (`FileContentBlock`) works out of the box without this extension and is the long-term direction. Use `voice_memory` today when decoupling text-only LLMs, ingesting long multipart recordings, or requiring per-bank ASR billing ledgers; uninstalling later leaves all extracted memories intact in native tables.

---

## 2. Backend HTTP API Usage

### 2.1 Retaining Audio via `/files/retain`

Audio ingestion reuses the native Hindsight multipart endpoint `POST /v1/default/banks/{bank_id}/files/retain`. You receive async operation handles immediately; Stage 1 runs `file_convert_retain` (ASR transcription), then Stage 2 runs standard `retain` memory extraction on the transcript.

* **Recommended for dedicated audio API callers — specify `parser="qianfan_asr"` explicitly**:
  Passing `parser` in either the top-level JSON `request` object or per-file `files_metadata[i].parser` guarantees requests are routed directly to Qianfan ASR (and fail fast if `voice_memory` is disabled or misconfigured, instead of unexpectedly falling through to `markitdown`).
* **Passing an ordered chain or omitting `parser`**:
  You may pass a list such as `["qianfan_asr", "markitdown"]`, or omit `parser` to use the server's `HINDSIGHT_API_FILE_PARSER` default (filtered by `HINDSIGHT_API_FILE_PARSER_ALLOWLIST` if configured).

```bash
curl -X POST "https://<host>/v1/default/banks/my-bank/files/retain" \
  -H "Authorization: Bearer <token>" \
  -F "files=@meeting.m4a" \
  -F 'request={"parser":"qianfan_asr","files_metadata":[{"context":"Weekly product sync"}]}'
```

*(Non-audio documents in a mixed batch can set `"parser": "markitdown"` per entry in `files_metadata[i]`, or rely on `["qianfan_asr", "markitdown"]`.)*

### 2.2 Querying Per-Bank ASR Usage & Billing Stats

`voice_memory` mounts two read-only endpoints under `/ext/voice/v1/...` using the same authentication, tenant context, bank alias resolution, and knowledge-bank / scoped-key guards as core bank APIs (`400` on knowledge banks, `403` for tag-scoped callers, `404` when bank does not exist):

#### List Individual ASR Attempts

`GET /ext/voice/v1/banks/{bank_id}/asr-usage`

| Query Parameter | Default | Description |
| --- | --- | --- |
| `provider` | *(all)* | Filter by ASR provider (e.g. `qianfan`). |
| `model` | *(all)* | Filter by ASR model (e.g. `qianfan-asr-v1`). |
| `status` | *(all)* | Filter by effective status: `succeeded`, `failed`, `in_progress`, or `unknown` (rows stuck `in_progress` past `deadline_at`). |
| `start_date`, `end_date` | *(none)* | ISO-8601 window bounds (`start_date` inclusive, `end_date` exclusive; naive datetimes assumed UTC). |
| `limit` | `50` | Max rows (`>= 1`; values above `500` are trimmed to `500`). |
| `offset` | `0` | Pagination offset (`>= 0`). |

Response (`AsrUsageListResponse`) includes `bank_id`, `total`, `limit`, `offset`, `retention_days` (`null` if retention pruning is disabled), and `items[]` with `id`, `status`, `started_at`, `ended_at`, `deadline_at`, `duration_ms`, `input_audio_ms`, `provider_audio_ms`, `provider_request_id`, `error_code` (`no_usable_transcript`, `transcription_failed`, `transcription_timeout`, `cancelled`), and `error`.

#### Aggregated Time-Bucket Stats

`GET /ext/voice/v1/banks/{bank_id}/asr-usage/stats`

| Query Parameter | Default | Description |
| --- | --- | --- |
| `period` | `7d` | Preset window & truncation: `1d` (hourly buckets), `7d`, or `30d` (daily buckets). |
| `split_by` | *(none)* | Set to `model` or `provider` to populate per-key `series` breakdowns in each bucket and `totals`. |
| `start_date`, `end_date` | *(none)* | Custom ISO-8601 range (switches `period` to `"custom"`, `trunc` to `"day"`). Returns `422` if combined with `period` or if `start_date >= end_date`. |

Response (`AsrUsageStatsResponse`) returns `buckets[]` and `totals` containing attempt counts per `status`, total `input_audio_ms`, `provider_audio_ms`, and `provider_duration_count`, alongside `retention_days`.

> **Bank Recreation Behavior**: If a bank is deleted and later recreated with the same `bank_id`, the new bank instance gets a new internal ID and starts with an empty ASR usage view on `/ext/voice/v1/...`. Historical rows from before deletion stay isolated in PostgreSQL so they never leak into the new instance.

---

## 3. Control Plane Web UI Behavior

### What Works Out of the Box

1. **Audio Upload**: In the Control Plane Web UI (**Upload Files** modal), `<input id="file-upload" type="file" multiple />` imposes no file-extension whitelist — users can select `.wav`, `.mp3`, and `.m4a` files directly (including alongside `.pdf` or `.txt` files).
2. **Operation Progress, Errors & Retry**:
   Stage 1 (`file_convert_retain`) and Stage 2 (`retain`) jobs appear natively in the **Documents** view and the **Operations** view, showing live status, validation/ASR failure messages (e.g. unsupported format, over duration, timeout, or empty transcript), cancellation, and manual retry while `HINDSIGHT_API_FILE_DELETE_AFTER_RETAIN=true` retains the audio payload.

### Current Web UI Limitations (Phase 1)

* **No Parser Dropdown in the Upload Modal**: The upstream Control Plane UI upload dialog does not send a `parser` field to `/api/files/retain`. Therefore, Web UI audio uploads **depend on the backend server setting `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown`**. If `qianfan_asr` is missing from `HINDSIGHT_API_FILE_PARSER`, Web UI audio uploads will fall through to `markitdown` instead of Qianfan ASR.
* **No Dedicated ASR Usage Page Yet**: Because Phase 1 declares `has_ui = False`, the Control Plane sidebar has no dedicated "ASR Usage / Billing" tab yet. Query per-bank usage via `GET /ext/voice/v1/banks/{bank_id}/asr-usage` and `/stats`, or monitor aggregate latency/durations on the Grafana dashboard.
