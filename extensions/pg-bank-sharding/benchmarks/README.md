# Benchmarks & Empirical Studies (`pg-bank-sharding`)

[简体中文](README.zh-CN.md)

Standalone manual microbenchmarks and empirical PostgreSQL scaling studies for `pg-bank-sharding`, organized by topic. All scripts under `benchmarks/` are intentionally excluded from CI (`tests/`).

## Topics

| Topic | Directory | Latest Report |
| :--- | :--- | :--- |
| **Online Promotion** | [online-promotion/](online-promotion/README.md) ([简体中文](online-promotion/README.zh-CN.md)) | [2026-12-07: PG 18.7 5M-row shared table / 500k-row whale promotion](online-promotion/reports/2026-12-07-pg18-5m-promotion.md) ([简体中文](online-promotion/reports/2026-12-07-pg18-5m-promotion.zh-CN.md)) |
| **Partial Vector Index Scaling** | [partial-index-scaling/](partial-index-scaling/README.md) ([简体中文](partial-index-scaling/README.zh-CN.md)) | [2026-12-09: Per-bank partial index cliff root cause & pooled rollover sizing (#67)](partial-index-scaling/reports/2026-12-09-pg17-pg18-partial-index-cliff.md) ([简体中文](partial-index-scaling/reports/2026-12-09-pg17-pg18-partial-index-cliff.zh-CN.md)) |
