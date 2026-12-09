# Per-Bank Partial Vector Index Scaling Benchmarks (`pg-bank-sharding`)

[简体中文](README.zh-CN.md)

Standalone manual microbenchmarks investigating why shared `memory_units` planning latency degrades past a few hundred indexed banks (upstream [vectorize-io/hindsight#3485](https://github.com/vectorize-io/hindsight/issues/3485)) and calibrating the per-pool bank cap for [#67](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/67). These scripts are intentionally excluded from CI (`tests/`).

## How to Run

The harness manages temporary Docker containers automatically under unified resource limits (default `--cpus 4 --memory 8g`; requires `docker` with `pgvector/pgvector:pg17` and `pgvector/pgvector:pg18`). Run from `extensions/pg-bank-sharding/`:

```bash
# Run all three unified suites (vfd + concurrency + fastpath) at 4 vCPU / 8 GB RAM
uv run python benchmarks/partial-index-scaling/bench_partial_index_scaling.py --suite all --cpus 4 --memory 8g

# Or run a single suite individually:
uv run python benchmarks/partial-index-scaling/bench_partial_index_scaling.py --suite vfd --cpus 4 --memory 8g
uv run python benchmarks/partial-index-scaling/bench_partial_index_scaling.py --suite concurrency --cpus 4 --memory 8g
uv run python benchmarks/partial-index-scaling/bench_partial_index_scaling.py --suite fastpath --cpus 4 --memory 8g
```

## Recorded Reports

- [2026-12-09: Per-Bank Partial Vector Index Cliff Root Cause & Pooled Rollover Sizing (#67)](reports/2026-12-09-pg17-pg18-partial-index-cliff.md) ([简体中文](reports/2026-12-09-pg17-pg18-partial-index-cliff.zh-CN.md))
