# Online Promotion Microbenchmarks (`pg-bank-sharding`)

[简体中文](README.zh-CN.md)

Standalone manual microbenchmarks for evaluating `pg-bank-sharding` online promotion throughput and operational boundaries at multi-million-row scale. These scripts are intentionally excluded from CI (`tests/`).

## How to Run

1. Start a temporary PostgreSQL 18 container with `pgvector` and enough `/dev/shm` for parallel HNSW index construction:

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

2. Run the benchmark from `extensions/pg-bank-sharding/`:

```bash
# Default: 5,000,000 shared memory_units (10 GB), promote 500k-row whale bank (+500k unit_entities +100k memory_links)
uv run python benchmarks/online-promotion/bench_online_promotion.py

# Quick smoke run (50k whale + 50k background)
uv run python benchmarks/online-promotion/bench_online_promotion.py --whale-units 50000 --bg-banks 1 --bg-units-per-bank 50000
```

3. Tear down the temporary container when finished:

```bash
docker rm -fv omh-bench-pg18
```

## Recorded Reports

- [2026-12-07: PostgreSQL 18.7 5M-row shared table / 500k-row whale bank promotion](reports/2026-12-07-pg18-5m-promotion.md) ([简体中文](reports/2026-12-07-pg18-5m-promotion.zh-CN.md))
