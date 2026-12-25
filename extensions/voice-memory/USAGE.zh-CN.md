# Voice Memory（`voice_memory`）—— 用户与接入使用指南

> **适用对象**：调用 Hindsight API / SDK 上传音频的应用开发者，以及通过 Control Plane Web UI 上传语音并核对用量的业务用户。
> **相关文档**：[部署与运维指南](DEPLOYMENT.zh-CN.md) | [后端设计文档](DESIGN.zh-CN.md) | [English User Guide](USAGE.md)

`voice_memory` 无缝接入 Hindsight 原生异步文件入库管线（`POST /v1/default/banks/{bank_id}/files/retain`），并在 `/ext/voice/v1/...` 下提供按 Bank 隔离的 ASR 用量明细与汇总统计接口。

---

## 1. 核心要点速览

* **支持的音频格式**：纯音频 `.wav`（未压缩 PCM）、`.mp3`、`.m4a`（纯音频 `M4A ` / `M4B ` 容器，禁止携带视频轨）。支持非 16 kHz 采样率及双声道/多声道音频直接入库。
* **零配额前置拦截**：空文件、伪造后缀、损坏文件、超过 `EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS`（默认 `3600` 秒）或超过 500 MB（同时受限于 `HINDSIGHT_API_FILE_CONVERSION_MAX_BATCH_SIZE_MB`）的音频，以及不受支持的媒体封装/编码（`.mp4`、`.mov`、`.pcm`、`.amr`、`.ogg`、`.flac`、`.aac`、`.wma`、`.webm`、`.mkv` 等）会在调用千帆前直接失败，**不消耗任何 ASR 配额**。
* **混合文档自动回退**：对于 `.pdf`、`.docx`、`.txt` 等非音频文档，解析器会抛出 `UnsupportedFileTypeError`，在诸如 `qianfan_asr,markitdown` 的默认链路下无缝交给 `markitdown` 处理。
* **Web UI 开箱可用（依赖后端配置）**：原生 Control Plane Web UI 上传框可直接选中 `.wav`/`.mp3`/`.m4a` 文件，但弹窗**不暴露解析器下拉选项**，因此需由运维在后端配置 `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown`。
* **过渡期方案与原生多模态 `retain` 的关系**：若业务已采用支持原生音频的多模态 LLM 且音频较短，直接走普通多模态 `retain`（`FileContentBlock`）无需安装本扩展，这也是更长期的端到端方向；当前 `voice_memory` 用于纯文本主模型解耦、长录音 `multipart` 上传及独立 ASR 对账，未来随时可无副作用卸载并切回原生多模态 `retain`。

---

## 2. 后端 HTTP API 使用方法

### 2.1 通过 `/files/retain` 上传音频

音频入库复用 Hindsight 原生 multipart 接口 `POST /v1/default/banks/{bank_id}/files/retain`。接口立即返回异步任务句柄：Stage 1 执行 `file_convert_retain`（语音转文本），Stage 2 执行常规 `retain`（从转写文本提取记忆）。

* **独立音频接入方建议显式指定 `parser="qianfan_asr"`**：
  在 JSON 表单字段 `request` 顶层或单个文件条目 `files_metadata[i].parser` 中显式传入 `"qianfan_asr"`，可确保请求精准路由至千帆 ASR；若服务端未启用扩展，请求会立即明确报错，而不会误降级到其他解析器。
* **显式指定多级链路或不传 `parser`**：
  支持传入数组形式如 `["qianfan_asr", "markitdown"]`，或省略 `parser` 以沿用服务端 `HINDSIGHT_API_FILE_PARSER` 默认链路（若服务端启用了 `HINDSIGHT_API_FILE_PARSER_ALLOWLIST`，请求需位于白名单内）。

```bash
curl -X POST "https://<host>/v1/default/banks/my-bank/files/retain" \
  -H "Authorization: Bearer <token>" \
  -F "files=@meeting.m4a" \
  -F 'request={"parser":"qianfan_asr","files_metadata":[{"context":"产品周会纪要"}]}'
```

> 若同一批混合上传普通文档与音频，可在 `files_metadata[i]` 中按文件分别指定 `"parser": "markitdown"` 与 `"parser": "qianfan_asr"`，或使用 `["qianfan_asr", "markitdown"]`。

### 2.2 查询 Bank 级 ASR 用量明细与统计

`voice_memory` 在 `/ext/voice/v1/...` 挂载了两个只读查询端点，沿用核心 API 的认证方式、租户上下文、Bank 别名解析及访问校验（Knowledge Bank 返回 `400`，带 Tag 作用域限制的调用方返回 `403`，Bank 不存在返回 `404`）：

#### 明细查询：`GET /ext/voice/v1/banks/{bank_id}/asr-usage`

| 查询参数 | 默认值 | 说明 |
| --- | --- | --- |
| `provider` | *(全部)* | 按服务商过滤（如 `qianfan`）。 |
| `model` | *(全部)* | 按模型过滤（如 `qianfan-asr-v1`）。 |
| `status` | *(全部)* | 按有效状态过滤：`succeeded`、`failed`、`in_progress` 或 `unknown`（超过 `deadline_at` 仍未结算的进行中记录）。 |
| `start_date`, `end_date` | *(无)* | ISO-8601 时间窗口（`start_date` 含头，`end_date` 不含尾；无时区默认按 UTC）。 |
| `limit` | `50` | 返回条数上限（`>= 1`；超过 `500` 会自动截断为 `500`）。 |
| `offset` | `0` | 分页偏移量（`>= 0`）。 |

响应体（`AsrUsageListResponse`）返回 `bank_id`、`total`、`limit`、`offset`、`retention_days`（关闭清理时为 `null`）以及 `items[]`，每条明细含 `id`、`status`、`started_at`、`ended_at`、`deadline_at`、`duration_ms`、`input_audio_ms`、`provider_audio_ms`、`provider_request_id`、`error_code`（`no_usable_transcript`、`transcription_failed`、`transcription_timeout`、`cancelled`）与 `error`。

#### 分时段汇总：`GET /ext/voice/v1/banks/{bank_id}/asr-usage/stats`

| 查询参数 | 默认值 | 说明 |
| --- | --- | --- |
| `period` | `7d` | 预设窗口与时间粒度：`1d`（按小时分桶）、`7d` 或 `30d`（按天分桶）。 |
| `split_by` | *(无)* | 可选 `model` 或 `provider`，在每个时间桶及 `totals` 中返回分组明细 `series`。 |
| `start_date`, `end_date` | *(无)* | 自定义 ISO-8601 起止时间（自动将 `period` 置为 `"custom"`、`trunc` 置为 `"day"`）。同时传 `period` 或 `start_date >= end_date` 时返回 `422`。 |

响应体（`AsrUsageStatsResponse`）返回各时间桶 `buckets[]`、汇总 `totals` 以及 `retention_days`（关闭清理时为 `null`），其中包含按 `status` 分布的请求数、累计 `input_audio_ms`、`provider_audio_ms` 及返回了厂商时长的请求条数 `provider_duration_count`。

> **Bank 重建隔离说明**：若删除某个 Bank 后使用相同 `bank_id` 重建，新 Bank 会分配新的内部 ID，因此 API 查询到的 ASR 用量从空记录重新开始；旧实例的用量流水仍留存在台账表中供计费系统核对，不会泄露给新 Bank。

---

## 3. Control Plane Web UI 使用说明

### 原生已具备的能力

1. **直接上传音频文件**：Control Plane Web UI 文件上传弹窗（`<input id="file-upload" type="file" multiple />`）未做后缀白名单拦截，用户可直接选择 `.wav`、`.mp3`、`.m4a` 上传（也支持与 `.pdf`/`.txt` 同批混合上传）。
2. **异步进度、报错与重试**：
   第一阶段 `file_convert_retain` 与第二阶段 `retain` 任务会自动出现在 **Documents** 与 **Operations** 页面中，可直接查看排队/转写进度、明确错误原因（如格式不支持、时长超限、超时、无有效语音等）、取消任务或在 `HINDSIGHT_API_FILE_DELETE_AFTER_RETAIN=true` 保留原始文件的前提下点击重试。

### 一期 Web UI 已知边界

* **上传弹窗无 Parser 下拉选择框**：上游前端弹窗提交 `/api/files/retain` 时不会附加 `parser` 字段，因此 **Web UI 上传场景强依赖后端配置 `HINDSIGHT_API_FILE_PARSER=qianfan_asr,markitdown`**。若后端未配置 `qianfan_asr`，Web UI 上传的音频将被路由至 `markitdown` 而非语音转写。
* **暂无专属 ASR 用量页面**：一期 `has_ui = False`，Control Plane 侧边栏暂不提供专门的 ASR 用量账单标签页；如需查看单 Bank 详细调用流水或统计，请直接调用 `GET /ext/voice/v1/banks/{bank_id}/asr-usage` 与 `/stats` 接口，或通过 Grafana 看板观测全局指标。
