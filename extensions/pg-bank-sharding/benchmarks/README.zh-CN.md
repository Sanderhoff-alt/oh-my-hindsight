# 基准测试与实证调研（`pg-bank-sharding`）

[English](README.md)

`pg-bank-sharding` 的独立手动微基准测试与 PostgreSQL 扩展性实证调研，按主题目录组织。`benchmarks/` 下的所有脚本均刻意置于 `tests/` 之外，不在 CI 中自动运行。

## 主题索引

| 主题 | 目录 | 最新报告 |
| :--- | :--- | :--- |
| **在线迁移（Online Promotion）** | [online-promotion/](online-promotion/README.zh-CN.md) ([English](online-promotion/README.md)) | [2026-12-07：PG 18.7 500 万行共享表 / 50 万行大 bank 在线迁移实测](online-promotion/reports/2026-12-07-pg18-5m-promotion.zh-CN.md) ([English](online-promotion/reports/2026-12-07-pg18-5m-promotion.md)) |
| **局部向量索引扩展性（Partial Index Scaling）** | [partial-index-scaling/](partial-index-scaling/README.zh-CN.md) ([English](partial-index-scaling/README.md)) | [2026-12-09：Per-Bank 局部向量索引劣化断崖根因分析与共享池上限标定（#67）](partial-index-scaling/reports/2026-12-09-pg17-pg18-partial-index-cliff.zh-CN.md) ([English](partial-index-scaling/reports/2026-12-09-pg17-pg18-partial-index-cliff.md)) |
