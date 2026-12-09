# 在线迁移微基准测试（`pg-bank-sharding`）

[English](README.md)

用于手动评估 `pg-bank-sharding` 在数百万行大表规模下在线迁移吞吐与 SQL 运维边界的独立微基准测试。本目录刻意放在 `tests/` 之外，不在 CI 中自动运行。

## 运行方式

1. 启动临时 PostgreSQL 18（含 `pgvector`）容器，并配置足够的 `/dev/shm` 以支持并行构建 HNSW 向量索引：

```bash
docker run -d --name omh-bench-pg18 \
  --shm-size=4g \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=hindsight \
  -p 55432:5432 \
  pgvector/pgvector:pg18 \
  -c shared_buffers=2GB \
  -c maintenance_work_mem=2GB \
  -c autovacuum_work_mem=64MB \
  -c work_mem=64MB \
  -c max_wal_size=8GB \
  -c checkpoint_completion_target=0.9 \
  -c max_parallel_maintenance_workers=4
```

2. 在 `extensions/pg-bank-sharding/` 目录下执行基准脚本：

```bash
# 默认规模：500 万行共享 memory_units（10 GB），迁出 50 万行大 bank（+ 50 万 unit_entities + 10 万 memory_links）
uv run python benchmarks/online-promotion/bench_online_promotion.py

# 快速冒烟（5 万大 bank + 5 万背景行）
uv run python benchmarks/online-promotion/bench_online_promotion.py --whale-units 50000 --bg-banks 1 --bg-units-per-bank 50000
```

3. 完成后销毁临时容器：

```bash
docker rm -fv omh-bench-pg18
```

## 历史测试报告

- [2026-12-07：PostgreSQL 18.7 500 万行共享表 / 50 万行大 bank 在线迁移实测](reports/2026-12-07-pg18-5m-promotion.zh-CN.md) ([English](reports/2026-12-07-pg18-5m-promotion.md))
