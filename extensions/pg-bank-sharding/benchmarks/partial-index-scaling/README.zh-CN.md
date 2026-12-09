# Per-Bank 局部向量索引扩展性基准测试（`pg-bank-sharding`）

[English](README.md)

独立手动微基准测试，用于定位共享 `memory_units` 表在数百个带索引 bank 后规划延迟劣化的底层根因（上游 [vectorize-io/hindsight#3485](https://github.com/vectorize-io/hindsight/issues/3485)），并为 [#67](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/67) 标定单共享池的 bank 上限。本目录刻意放在 `tests/` 之外，不在 CI 中自动运行。

## 运行方式

测试脚本会自动启停临时 Docker 容器，并统一默认资源限额（`--cpus 4 --memory 8g`；需本机安装 `docker` 并可拉取 `pgvector/pgvector:pg17` 与 `pgvector/pgvector:pg18`）。在 `extensions/pg-bank-sharding/` 目录下执行：

```bash
# 一次跑完全部 3 组统一实验（vfd + concurrency + fastpath，统一 4 vCPU / 8 GB 内存）
uv run python benchmarks/partial-index-scaling/bench_partial_index_scaling.py --suite all --cpus 4 --memory 8g

# 或单独运行其中某一组：
uv run python benchmarks/partial-index-scaling/bench_partial_index_scaling.py --suite vfd --cpus 4 --memory 8g
uv run python benchmarks/partial-index-scaling/bench_partial_index_scaling.py --suite concurrency --cpus 4 --memory 8g
uv run python benchmarks/partial-index-scaling/bench_partial_index_scaling.py --suite fastpath --cpus 4 --memory 8g
```

## 历史测试报告

- [2026-12-09：Per-Bank 局部向量索引劣化断崖根因分析与共享池上限标定（#67）](reports/2026-12-09-pg17-pg18-partial-index-cliff.zh-CN.md) ([English](reports/2026-12-09-pg17-pg18-partial-index-cliff.md))
