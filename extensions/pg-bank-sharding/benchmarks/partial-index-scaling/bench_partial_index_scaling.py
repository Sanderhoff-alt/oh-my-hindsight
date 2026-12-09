"""Manual microbenchmark for per-bank partial vector index scaling on PostgreSQL 17 & 18.

Provides three unified Docker-based experiment suites under identical resource caps
(default: 4 vCPU / 8 GB RAM) and identical Hindsight-shaped schema (15 fixed indexes
+ 3 partial HNSW indexes per bank):

  1. ``vfd``         - Isolates the ~15x planning latency cliff across RLIMIT_NOFILE,
                       max_files_per_process, and max_locks_per_transaction.
  2. ``concurrency`` - Compares PG 17 vs PG 18 concurrent 6-arm UNION ALL throughput,
                       p50/p95 latency, and LWLock:LockManager wait ratios at defaults.
  3. ``fastpath``    - Inspects pg_locks fast-path slot usage and LWLock:LockManager
                       under default (64) vs raised (1024) max_locks_per_transaction.

Not run in CI. See benchmarks/partial-index-scaling/README.md for usage and reports.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
import time
from typing import Sequence

import asyncpg

DEFAULT_CONTAINER = "omh-bench-partial-idx"
DEFAULT_PORT = 55439
DEFAULT_PASSWORD = "postgres"
VEC_384 = "[" + ",".join(["0.01"] * 384) + "]"

FIXED_INDEX_DDLS: tuple[str, ...] = (
    "CREATE INDEX idx_mu_bank_id ON memory_units (bank_id)",
    "CREATE INDEX idx_mu_bank_ft ON memory_units (bank_id, fact_type)",
    "CREATE INDEX idx_mu_bank_updated ON memory_units (bank_id, updated_at DESC)",
    "CREATE INDEX idx_mu_bank_event ON memory_units (bank_id, event_date DESC)",
    "CREATE INDEX idx_mu_tags ON memory_units USING gin (tags)",
    "CREATE INDEX idx_mu_ft_updated ON memory_units (fact_type, updated_at DESC)",
    "CREATE INDEX idx_mu_bank_ft_event ON memory_units (bank_id, fact_type, event_date DESC)",
    "CREATE INDEX idx_mu_bank_ft_updated ON memory_units (bank_id, fact_type, updated_at DESC)",
    "CREATE INDEX idx_mu_world_only ON memory_units (bank_id, updated_at DESC) WHERE fact_type = 'world'",
    "CREATE INDEX idx_mu_exp_only ON memory_units (bank_id, updated_at DESC) WHERE fact_type = 'experience'",
    "CREATE INDEX idx_mu_obs_only ON memory_units (bank_id, updated_at DESC) WHERE fact_type = 'observation'",
    "CREATE INDEX idx_mu_bank_text ON memory_units (bank_id, text)",
    "CREATE INDEX idx_mu_event_only ON memory_units (event_date DESC)",
    "CREATE INDEX idx_mu_updated_only ON memory_units (updated_at DESC)",
)

SIMPLE_QUERY = "SELECT id FROM memory_units WHERE bank_id = $1 LIMIT 1"

UNION_6ARM_QUERY = " UNION ALL ".join(
    [
        f"(SELECT id FROM memory_units WHERE bank_id = $1 AND fact_type = '{ft}' "
        "ORDER BY embedding <=> $2::vector LIMIT 20)"
        for ft in ("world", "experience", "observation")
    ]
    * 2
)


def _docker_stop(container: str) -> None:
    subprocess.run(["docker", "rm", "-fv", container], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _docker_start(
    *,
    container: str,
    image: str,
    port: int,
    nofile: int,
    max_files_per_process: int,
    max_locks_per_transaction: int,
    cpus: str | None,
    memory: str | None,
) -> None:
    _docker_stop(container)
    cmd = [
        "docker",
        "run",
        "-d",
        "--rm",
        "--name",
        container,
        "--ulimit",
        f"nofile={nofile}:{nofile}",
        "-e",
        f"POSTGRES_PASSWORD={DEFAULT_PASSWORD}",
        "-p",
        f"127.0.0.1:{port}:5432",
    ]
    if cpus:
        cmd.append(f"--cpus={cpus}")
    if memory:
        cmd.append(f"--memory={memory}")
    cmd.extend(
        [
            image,
            "postgres",
            "-c",
            f"max_files_per_process={max_files_per_process}",
            "-c",
            f"max_locks_per_transaction={max_locks_per_transaction}",
        ]
    )
    subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL)


def _backend_fd_count(container: str, pid: int) -> int:
    try:
        out = subprocess.check_output(
            ["docker", "exec", container, "sh", "-c", f"ls -1 /proc/{pid}/fd 2>/dev/null | wc -l"],
            stderr=subprocess.DEVNULL,
        ).decode()
        return int(out.strip())
    except Exception:
        return -1


async def _wait_ready(port: int) -> tuple[str, str, str, str]:
    for _ in range(80):
        try:
            conn = await asyncpg.connect(
                host="127.0.0.1",
                port=port,
                user="postgres",
                password=DEFAULT_PASSWORD,
                database="postgres",
            )
            try:
                ver = str(await conn.fetchval("SHOW server_version"))
                mfp = str(await conn.fetchval("SHOW max_files_per_process"))
                mlpt = str(await conn.fetchval("SHOW max_locks_per_transaction"))
                mc = str(await conn.fetchval("SHOW max_connections"))
                return ver, mfp, mlpt, mc
            finally:
                await conn.close()
        except Exception:
            await asyncio.sleep(0.25)
    raise RuntimeError(f"PostgreSQL on port {port} did not become ready in time")


async def _setup_schema(conn: asyncpg.Connection) -> None:
    await conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
    await conn.execute(
        """
        CREATE TABLE memory_units (
            id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            bank_id text NOT NULL,
            fact_type text NOT NULL,
            text text NOT NULL DEFAULT '',
            tags text[] NOT NULL DEFAULT '{}',
            updated_at timestamptz NOT NULL DEFAULT now(),
            event_date timestamptz NOT NULL DEFAULT now(),
            embedding vector(384)
        )
        """
    )
    for ddl in FIXED_INDEX_DDLS:
        await conn.execute(ddl)
    await conn.execute(
        "INSERT INTO memory_units (bank_id, fact_type, text, embedding) "
        "SELECT 'bank_0001', 'world', 'sample memory ' || g, $1::vector FROM generate_series(1, 30) g",
        VEC_384,
    )


async def _add_banks(conn: asyncpg.Connection, start_bank: int, target_banks: int) -> None:
    for i in range(start_bank + 1, target_banks + 1):
        bid = f"bank_{i:04d}"
        for ft, suf in (("world", "w"), ("experience", "e"), ("observation", "o")):
            await conn.execute(
                f"CREATE INDEX idx_mu_{suf}_{i:04d} ON memory_units "
                f"USING hnsw (embedding vector_cosine_ops) "
                f"WHERE fact_type = '{ft}' AND bank_id = '{bid}'"
            )
    await conn.execute("ANALYZE memory_units")


async def _measure_planning(
    port: int,
    container: str,
) -> tuple[float, float, float, int, dict[bool, int]]:
    conn = await asyncpg.connect(
        host="127.0.0.1",
        port=port,
        user="postgres",
        password=DEFAULT_PASSWORD,
        database="postgres",
    )
    try:
        for _ in range(2):
            await conn.fetchval(f"EXPLAIN (ANALYZE, FORMAT JSON) {SIMPLE_QUERY}", "bank_0001")
            await conn.fetchval(f"EXPLAIN (ANALYZE, FORMAT JSON) {UNION_6ARM_QUERY}", "bank_0001", VEC_384)

        simple_plans: list[float] = []
        union_plans: list[float] = []
        union_execs: list[float] = []
        for _ in range(5):
            raw_simple = await conn.fetchval(f"EXPLAIN (ANALYZE, FORMAT JSON) {SIMPLE_QUERY}", "bank_0001")
            simple_plans.append(float(json.loads(raw_simple)[0]["Planning Time"]))
            raw_union = await conn.fetchval(f"EXPLAIN (ANALYZE, FORMAT JSON) {UNION_6ARM_QUERY}", "bank_0001", VEC_384)
            parsed = json.loads(raw_union)[0]
            union_plans.append(float(parsed["Planning Time"]))
            union_execs.append(float(parsed["Execution Time"]))

        pid = int(await conn.fetchval("SELECT pg_backend_pid()"))
        fds = _backend_fd_count(container, pid)

        async with conn.transaction():
            await conn.fetch(UNION_6ARM_QUERY, "bank_0001", VEC_384)
            lock_rows = await conn.fetch(
                "SELECT fastpath, count(*) AS cnt FROM pg_locks "
                "WHERE pid = pg_backend_pid() AND locktype = 'relation' GROUP BY 1"
            )
        lock_dist = {bool(r["fastpath"]): int(r["cnt"]) for r in lock_rows}
        simple_plans.sort()
        union_plans.sort()
        union_execs.sort()
        return simple_plans[2], union_plans[2], union_execs[2], fds, lock_dist
    finally:
        await conn.close()


async def _run_concurrency_probe(
    *,
    port: int,
    concurrency: int,
    duration_s: float,
) -> tuple[float, float, float, float, int]:
    pool = await asyncpg.create_pool(
        host="127.0.0.1",
        port=port,
        user="postgres",
        password=DEFAULT_PASSWORD,
        database="postgres",
        min_size=concurrency,
        max_size=concurrency,
        statement_cache_size=0,
    )
    latencies: list[float] = []
    waits: dict[str, int] = {}
    errors = 0
    stop = False

    async def sampler() -> None:
        mon = await asyncpg.connect(
            host="127.0.0.1",
            port=port,
            user="postgres",
            password=DEFAULT_PASSWORD,
            database="postgres",
        )
        try:
            while not stop:
                rows = await mon.fetch(
                    "SELECT wait_event_type, wait_event, count(*) AS cnt "
                    "FROM pg_stat_activity "
                    "WHERE pid <> pg_backend_pid() AND state = 'active' GROUP BY 1, 2"
                )
                for r in rows:
                    key = f"{r['wait_event_type'] or 'CPU'}:{r['wait_event'] or 'Running'}"
                    waits[key] = waits.get(key, 0) + int(r["cnt"])
                await asyncio.sleep(0.025)
        finally:
            await mon.close()

    async def worker(wid: int) -> None:
        nonlocal errors
        while not stop:
            bid = f"bank_{(wid % 10) + 1:04d}"
            t0 = time.perf_counter()
            try:
                async with pool.acquire() as c:
                    await c.fetch(UNION_6ARM_QUERY, bid, VEC_384)
                latencies.append((time.perf_counter() - t0) * 1000.0)
            except Exception:
                errors += 1
                await asyncio.sleep(0.05)

    async def warm_one() -> None:
        async with pool.acquire() as c:
            await c.fetch(UNION_6ARM_QUERY, "bank_0001", VEC_384)

    try:
        await asyncio.gather(*[warm_one() for _ in range(min(concurrency, 16))])
        samp_task = asyncio.create_task(sampler())
        workers = [asyncio.create_task(worker(i)) for i in range(concurrency)]
        await asyncio.sleep(duration_s)
        stop = True
        await asyncio.gather(*workers)
        await samp_task
    finally:
        await pool.close()

    total_waits = sum(waits.values()) or 1
    lm_pct = 100.0 * waits.get("LWLock:LockManager", 0) / total_waits
    if latencies:
        latencies.sort()
        p50 = latencies[len(latencies) // 2]
        p95 = latencies[int(len(latencies) * 0.95)]
        qps = len(latencies) / duration_s
    else:
        p50 = p95 = qps = 0.0
    return qps, p50, p95, lm_pct, errors


async def _run_vfd_suite(args: argparse.Namespace) -> None:
    print(
        f"\n================ SUITE 1: VFD CLIFF ISOLATION "
        f"(Docker {args.vfd_image}, cpus={args.cpus}, mem={args.memory}) ================",
        flush=True,
    )
    cases = [
        ("A: nofile=256 mfp=1000 mlpt=64", 256, 1000, 64),
        ("B: nofile=65536 mfp=1000 mlpt=64", 65536, 1000, 64),
        ("C: nofile=65536 mfp=4096 mlpt=64", 65536, 4096, 64),
        ("D: nofile=65536 mfp=4096 mlpt=256", 65536, 4096, 256),
    ]
    steps = [10, 60, 70, 80, 100, 200, 300, 350, 500]
    for label, nofile, mfp, mlpt in cases:
        print(f"\n--- {label} ---", flush=True)
        _docker_start(
            container=args.container,
            image=args.vfd_image,
            port=args.port,
            nofile=nofile,
            max_files_per_process=mfp,
            max_locks_per_transaction=mlpt,
            cpus=args.cpus,
            memory=args.memory,
        )
        try:
            ver, actual_mfp, actual_mlpt, _ = await _wait_ready(args.port)
            print(f"Server: {ver} | mfp={actual_mfp}, mlpt={actual_mlpt}", flush=True)
            admin = await asyncpg.connect(
                host="127.0.0.1",
                port=args.port,
                user="postgres",
                password=DEFAULT_PASSWORD,
                database="postgres",
            )
            try:
                await _setup_schema(admin)
                created = 0
                for target in steps:
                    await _add_banks(admin, created, target)
                    created = target
                    idx_cnt = int(
                        await admin.fetchval("SELECT count(*) FROM pg_indexes WHERE tablename = 'memory_units'")
                    )
                    simple_ms, union_plan_ms, union_exec_ms, fds, _ = await _measure_planning(
                        args.port, args.container
                    )
                    print(
                        f"  banks={target:3d} idx={idx_cnt:4d} | fds={fds:4d} | "
                        f"simple={simple_ms:6.2f}ms | 6arm_plan={union_plan_ms:7.2f}ms | exec={union_exec_ms:4.2f}ms",
                        flush=True,
                    )
            finally:
                await admin.close()
        finally:
            _docker_stop(args.container)


async def _run_concurrency_suite(args: argparse.Namespace) -> None:
    print(
        f"\n================ SUITE 2: PG17 vs PG18 DEFAULT CONCURRENCY "
        f"(cpus={args.cpus}, mem={args.memory}, nofile={args.nofile}, "
        f"mfp={args.max_files_per_process}, mlpt={args.max_locks_per_transaction}) ================",
        flush=True,
    )
    bank_steps = sorted(set(args.banks))
    for image in args.images:
        print(f"\n=== Image: {image} ===", flush=True)
        _docker_start(
            container=args.container,
            image=image,
            port=args.port,
            nofile=args.nofile,
            max_files_per_process=args.max_files_per_process,
            max_locks_per_transaction=args.max_locks_per_transaction,
            cpus=args.cpus,
            memory=args.memory,
        )
        try:
            ver, mfp, mlpt, mc = await _wait_ready(args.port)
            print(f"Server: {ver} | mfp={mfp}, mlpt={mlpt}, max_connections={mc}", flush=True)
            admin = await asyncpg.connect(
                host="127.0.0.1",
                port=args.port,
                user="postgres",
                password=DEFAULT_PASSWORD,
                database="postgres",
            )
            try:
                await _setup_schema(admin)
                created = 0
                for target in bank_steps:
                    await _add_banks(admin, created, target)
                    created = target
                    idx_cnt = int(
                        await admin.fetchval("SELECT count(*) FROM pg_indexes WHERE tablename = 'memory_units'")
                    )
                    simple_ms, union_plan_ms, union_exec_ms, fds, lock_dist = await _measure_planning(
                        args.port, args.container
                    )
                    print(
                        f"\n--- banks={target:3d} idx={idx_cnt:4d} fds={fds:4d} | simple={simple_ms:5.2f}ms "
                        f"6arm_plan={union_plan_ms:6.2f}ms exec={union_exec_ms:4.2f}ms | "
                        f"pg_locks(fastpath={lock_dist.get(True, 0)}, main={lock_dist.get(False, 0)}) ---",
                        flush=True,
                    )
                    for conc in args.concurrencies:
                        qps, p50, p95, lm_pct, errs = await _run_concurrency_probe(
                            port=args.port,
                            concurrency=conc,
                            duration_s=args.duration,
                        )
                        err_note = f" | errors={errs}" if errs else ""
                        print(
                            f"  conc={conc:2d} | qps={qps:7.1f} | p50={p50:6.2f}ms | "
                            f"p95={p95:6.2f}ms | LWLock:LockManager={lm_pct:5.1f}%{err_note}",
                            flush=True,
                        )
            finally:
                await admin.close()
        finally:
            _docker_stop(args.container)


async def _run_fastpath_suite(args: argparse.Namespace) -> None:
    print(
        f"\n================ SUITE 3: FAST-PATH & LOCKMANAGER VERIFICATION "
        f"(200 banks, cpus={args.cpus}, mem={args.memory}, nofile={args.nofile}, mfp=1000) ================",
        flush=True,
    )
    for image in args.images:
        for mlpt in (64, 1024):
            _docker_start(
                container=args.container,
                image=image,
                port=args.port,
                nofile=args.nofile,
                max_files_per_process=1000,
                max_locks_per_transaction=mlpt,
                cpus=args.cpus,
                memory=args.memory,
            )
            try:
                ver, _, actual_mlpt, _ = await _wait_ready(args.port)
                admin = await asyncpg.connect(
                    host="127.0.0.1",
                    port=args.port,
                    user="postgres",
                    password=DEFAULT_PASSWORD,
                    database="postgres",
                )
                try:
                    await _setup_schema(admin)
                    await _add_banks(admin, 0, 200)
                finally:
                    await admin.close()
                _, union_plan_ms, _, _, lock_dist = await _measure_planning(args.port, args.container)
                print(
                    f"\n--- {image} ({ver.split()[0]}) mlpt={actual_mlpt} | 6arm_plan={union_plan_ms:.2f}ms | "
                    f"pg_locks(fastpath={lock_dist.get(True, 0)}, main={lock_dist.get(False, 0)}) ---",
                    flush=True,
                )
                for conc in (8, 16, 32):
                    qps, p50, p95, lm_pct, errs = await _run_concurrency_probe(
                        port=args.port,
                        concurrency=conc,
                        duration_s=args.duration,
                    )
                    err_note = f" | errors={errs}" if errs else ""
                    print(
                        f"  conc={conc:2d} | qps={qps:7.1f} | p50={p50:6.2f}ms | "
                        f"p95={p95:6.2f}ms | LWLock:LockManager={lm_pct:5.1f}%{err_note}",
                        flush=True,
                    )
            finally:
                _docker_stop(args.container)


async def _dispatch(args: argparse.Namespace) -> None:
    if args.suite in ("vfd", "all"):
        await _run_vfd_suite(args)
    if args.suite in ("concurrency", "all"):
        await _run_concurrency_suite(args)
    if args.suite in ("fastpath", "all"):
        await _run_fastpath_suite(args)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Unified Docker benchmark suite for per-bank partial vector index scaling on PG 17 & 18.",
    )
    parser.add_argument(
        "--suite",
        choices=["vfd", "concurrency", "fastpath", "all"],
        default="all",
        help="Experiment suite to execute (default: all).",
    )
    parser.add_argument(
        "--images",
        nargs="+",
        default=["pgvector/pgvector:pg17", "pgvector/pgvector:pg18"],
        help="Docker images for concurrency and fastpath suites.",
    )
    parser.add_argument(
        "--vfd-image",
        type=str,
        default="pgvector/pgvector:pg18",
        help="Docker image for the VFD cliff isolation suite.",
    )
    parser.add_argument(
        "--banks",
        nargs="+",
        type=int,
        default=[100, 200, 250, 300],
        help="Bank counts for the concurrency suite (3 partial HNSW indexes per bank).",
    )
    parser.add_argument(
        "--concurrencies",
        nargs="+",
        type=int,
        default=[1, 4, 8, 16, 32],
        help="Concurrent client worker counts for the concurrency suite.",
    )
    parser.add_argument("--duration", type=float, default=2.5, help="Duration in seconds per concurrency step.")
    parser.add_argument("--nofile", type=int, default=65536, help="Container RLIMIT_NOFILE soft/hard limit.")
    parser.add_argument("--max-files-per-process", type=int, default=1000, help="PostgreSQL max_files_per_process.")
    parser.add_argument(
        "--max-locks-per-transaction", type=int, default=64, help="PostgreSQL max_locks_per_transaction."
    )
    parser.add_argument("--cpus", type=str, default="4", help="Docker --cpus limit (default: 4).")
    parser.add_argument("--memory", type=str, default="8g", help="Docker --memory limit (default: 8g).")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Localhost port mapped to container 5432.")
    parser.add_argument("--container", type=str, default=DEFAULT_CONTAINER, help="Temporary Docker container name.")
    return parser.parse_args(argv)


def main() -> None:
    asyncio.run(_dispatch(_parse_args()))


if __name__ == "__main__":
    main()
