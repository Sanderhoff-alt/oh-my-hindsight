# `voice-memory`

[English](README.md)

为 Hindsight Memory Bank 提供彻底全异步的录音写入能力。客户端向 `POST /ext/voice/v1/banks/{bank_id}/retain` 上传录音后立即拿到 `202 Accepted` 和 `job_id`，通过 `GET /ext/voice/v1/banks/{bank_id}/jobs/{job_id}` 追踪全链路进度。后台 Worker 完成转写后将文本交接给原生异步 `retain`，随后清理临时录音对象；Agent 使用原生文本 `recall` 查询写入后的记忆。

导入历史录音时可用 `timestamp` 指定实际录音时间，用 `document_id` 标识要替换记忆的录音，用 `tags` 指定原生召回可见范围。 [写入表单字段](DESIGN.zh-CN.md#语音写入post)

一期在 Worker 内接入百度智能云千帆音频文件转写极速版大模型（`topspeed`），直接复用 Hindsight 的 `FileStorage`（`s3` / `gcs` / `azure` 走预签名 `speech_url`，或 `native` PostgreSQL 回退走 Base64），并提供按 Bank 查询的 ASR 用量明细与汇总、运维指标及 Grafana 看板。 [ASR 用量接口](DESIGN.zh-CN.md#asr-用量接口)

目前处于设计阶段，目录中的 Python 命名空间用于后续实现。计划通过 `HttpExtension`（`id="voice_memory"`）挂载接入与查询接口，并通过 `hindsight-ext-composite` 挂载 `worker_runner`，使后台 ASR 执行在单机一体和分布式部署下均自然跟随 Worker 角色运行。

```text
voice-memory/
  README.md
  README.zh-CN.md
  DESIGN.md
  DESIGN.zh-CN.md
  src/voice_memory/__init__.py
```

首批可运行路由和行为测试完成后再加入 `pyproject.toml` 和 Manifest。现有构建与 CI 会自动发现含 `pyproject.toml` 的扩展目录。

## 部署配置

在 API 与 Worker 工作负载的 `OMH_ENABLED_EXTENSIONS` 中启用 `voice_memory`，并在 Worker 运行时注入 `EXT_VOICE_MEMORY_QIANFAN_API_KEY`（单机 `HINDSIGHT_API_WORKER_ENABLED=true` 时即 API 自身；分布式分离时为独立 `hindsight-worker`）。生产跑满千帆 500 MB / 1 小时上限需配置对象存储 `FileStorage`（`s3` / `gcs` / `azure`）。 [环境变量](DESIGN.zh-CN.md#环境变量)

一期交付可导入的 Grafana ASR 运维看板，采集 API 与 Worker 两侧 `/metrics` 端点的指标。

## 文档

- [后端设计（简体中文）](DESIGN.zh-CN.md)
- [Backend design (English)](DESIGN.md)
