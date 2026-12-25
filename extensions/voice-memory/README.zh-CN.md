# `voice-memory`

[English](README.md)

基于 Hindsight 原生 `FileParser` 管道构建的语音记忆扩展。客户端直接通过原生 `POST /v1/default/banks/{bank_id}/files/retain` 上传音频（`wav`、`mp3`、`m4a`，指定 `parser="qianfan_asr"` 或配置默认解析链 `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown`），通过原生 `/operations` 轮询或成功回调 `retain.completed` Webhook 追踪进展，最终由 Agent 使用原生文本 `recall` 检索提取出的记忆。 [写入入口](DESIGN.zh-CN.md#写入入口)

> **定位说明（过渡期方案）**：从长远看，随着原生多模态大模型音频理解能力增强与成本下降，直接通过 Hindsight 原生多模态 `retain`（`FileContentBlock`）将音频交给多模态模型端到端抽取记忆是更简洁、零扩展依赖且保留副语言信息的长期方向。`voice-memory` 当前作为**过渡期/特定工程约束下的实用桥接方案**，主要面向主抽取模型为纯文本、需要 `multipart` 上传长录音（上限 500 MB）或需要独立 ASR 账单对账的场景；由于提取出的记忆全部落在 Hindsight 原生表，未来切回原生多模态 `retain` 并卸载本扩展对存量记忆零副作用。

一期将百度智能云千帆极速版（`topspeed`）实现为 `QianfanASRParser`，内置纯 Python 音频校验（`wave` + `tinytag`），在独立中心化扩展 schema 落库权威计费与对账账本（`_omh_voice_memory.asr_usage`，默认保留 90 天，按 `tenant_schema` + `bank_internal_id` 隔离，支持单租户与多租户统一对账），提供与原生 `llm-requests` 对齐的 Bank 级查询接口（`GET /ext/voice/v1/banks/{bank_id}/asr-usage` 与 `/stats`），并交付 OTel 指标与独立 Grafana 看板。 [ASR 计费账本](DESIGN.zh-CN.md#asr-计费账本与查询接口)

扩展通过 `hindsight-ext-composite`（`ExtensionPackageManifest.file_parsers` + `omh-worker`）配合 `VoiceMemoryHttpExtension`（`id="voice_memory"`），在不修改 `upstream/hindsight/` 的前提下同时向 `hindsight-api` 与独立 `hindsight-worker` 安全注册 `qianfan_asr` 并运行 `_omh_voice_memory` 迁移。 [扩展集成与零上游修改接线](DESIGN.zh-CN.md#3-扩展集成与零上游修改接线)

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

## 部署配置

在 API 与 Worker 工作负载的 `OMH_ENABLED_EXTENSIONS` 中启用 `voice_memory`，在执行 ASR 的运行时提供 `EXT_VOICE_MEMORY_QIANFAN_API_KEY`（单机一体 `HINDSIGHT_API_WORKER_ENABLED=true` 为 API 进程，分布式分离时为接入 `omh-worker` 的独立 `hindsight-worker`）；如需展示队列深度指标请开启 `HINDSIGHT_API_METRICS_BACKLOG_ENABLED=true`。音频体积门禁直接复用原生 `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB`（默认 `100` MB），并在代码内强制不超过千帆 500 MB 硬上限。 [环境变量](DESIGN.zh-CN.md#环境变量)

一期交付独立的 Grafana 运维看板（本扩展包内置 `monitoring/grafana/dashboards/voice-memory.json`），采集 API 与 Worker 两侧 `/metrics` 的 `file_convert_retain` 队列面板与 ASR 成功率/时长/延迟面板。

## 文档

- [部署与运维指南（简体中文）](DEPLOYMENT.zh-CN.md) | [Deployment & Operations Guide (English)](DEPLOYMENT.md)
- [用户与接入使用指南（简体中文）](USAGE.zh-CN.md) | [User & Integration Guide (English)](USAGE.md)
- [后端设计（简体中文）](DESIGN.zh-CN.md) | [Backend design (English)](DESIGN.md)
