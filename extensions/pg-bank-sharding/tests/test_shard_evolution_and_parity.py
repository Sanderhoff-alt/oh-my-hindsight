"""CI gates for upstream Alembic baseline audit, full pg_catalog parity, and shard evolution."""

from __future__ import annotations

import ast
import asyncio
import os
import re
import uuid
from collections.abc import Iterator
from pathlib import Path

import asyncpg
import hindsight_api
import pytest
from alembic import command
from alembic.config import Config
from hindsight_api.engine.schema import STORE_TABLES
from hindsight_api.migrations import run_migrations_for_schemas
from hindsight_ext_composite.migrations import run_extension_migrations, version_table_name
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from pg_bank_sharding.ddl import (
    SHARD_STORE_TABLE_SET,
    SHARD_TABLE_ORDER,
    provision_bank_tables,
    safe_prefixed_ident,
)
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.router import ROUTES_TABLE, BankRoute, RouteStore, ShardingConfig, fq_ident
from pg_bank_sharding.shard_steps import (
    SHARD_STEPS,
    VERIFIED_UPSTREAM_ALEMBIC_HEADS,
    ShardStep,
    latest_shard_schema_version,
    validate_shard_steps,
)
from pg_bank_sharding.upgrade import (
    _get_core_alembic_revision,
    reconcile_schema_templates_and_shards,
    sync_route_tables_and_revision,
)

_VECTOR_AM_NAMES = frozenset({"hnsw", "diskann", "vchordrq", "scann", "ivfflat"})


# ---------------------------------------------------------------------------
# Gate 1: Fast pure-Python upstream compatibility & ShardStep registry gates
# ---------------------------------------------------------------------------


def _parse_alembic_versions_graph(versions_dir: Path) -> tuple[dict[str, str], dict[str, list[str]], tuple[str, ...]]:
    """Parse ``(rev -> filename, rev -> down_revisions, sorted_heads)`` from an Alembic versions dir."""
    rev_to_file: dict[str, str] = {}
    rev_to_downs: dict[str, list[str]] = {}
    referenced_downs: set[str] = set()

    for py_file in sorted(versions_dir.glob("*.py")):
        if py_file.name == "__init__.py":
            continue
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        rev: str | None = None
        downs: list[str] = []
        for stmt in tree.body:
            target_name: str | None = None
            val_node: ast.expr | None = None
            if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
                target_name = stmt.targets[0].id
                val_node = stmt.value
            elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                target_name = stmt.target.id
                val_node = stmt.value
            if target_name == "revision" and isinstance(val_node, ast.Constant) and isinstance(val_node.value, str):
                rev = val_node.value
            elif target_name == "down_revision":
                if isinstance(val_node, ast.Constant) and isinstance(val_node.value, str):
                    downs = [val_node.value]
                elif isinstance(val_node, (ast.Tuple, ast.List)):
                    downs = [
                        elt.value
                        for elt in val_node.elts
                        if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
                    ]
        if rev:
            rev_to_file[rev] = py_file.name
            rev_to_downs[rev] = downs
            referenced_downs.update(downs)

    heads = tuple(sorted(rev for rev in rev_to_file if rev not in referenced_downs))
    return rev_to_file, rev_to_downs, heads


def _revisions_reachable_from(roots: tuple[str, ...], rev_to_downs: dict[str, list[str]]) -> set[str]:
    visited: set[str] = set()
    stack = list(roots)
    while stack:
        cur = stack.pop()
        if cur in visited or cur not in rev_to_downs:
            continue
        visited.add(cur)
        stack.extend(rev_to_downs[cur])
    return visited


def test_upstream_store_tables_match_shard_table_order() -> None:
    """Fail CI immediately if upstream Hindsight adds, removes, or renames any STORE_TABLES entry."""
    assert set(SHARD_TABLE_ORDER) == set(STORE_TABLES), (
        "Upstream hindsight_api.engine.schema.STORE_TABLES drifted from pg_bank_sharding.ddl.SHARD_TABLE_ORDER. "
        f"Missing from SHARD_TABLE_ORDER: {sorted(set(STORE_TABLES) - set(SHARD_TABLE_ORDER))}; "
        f"Extra in SHARD_TABLE_ORDER: {sorted(set(SHARD_TABLE_ORDER) - set(STORE_TABLES))}"
    )
    assert len(SHARD_TABLE_ORDER) == len(STORE_TABLES)


def test_upstream_alembic_heads_match_verified_baseline() -> None:
    """Fail CI when upstream/hindsight adds un-audited Alembic revisions beyond the verified baseline."""
    versions_dir = Path(hindsight_api.__file__).resolve().parent / "alembic" / "versions"
    assert versions_dir.is_dir(), f"Upstream Alembic versions directory not found: {versions_dir}"

    rev_to_file, rev_to_downs, actual_heads = _parse_alembic_versions_graph(versions_dir)
    expected_heads = tuple(sorted(VERIFIED_UPSTREAM_ALEMBIC_HEADS))
    if actual_heads != expected_heads:
        baseline_ancestors = _revisions_reachable_from(expected_heads, rev_to_downs)
        actual_ancestors = _revisions_reachable_from(actual_heads, rev_to_downs)
        new_revs = sorted(actual_ancestors - baseline_ancestors)
        new_files = [f"{r} ({rev_to_file.get(r, '?')})" for r in new_revs]
        pytest.fail(
            "Upstream Hindsight Alembic heads changed!\n"
            f"  Verified baseline: {expected_heads}\n"
            f"  Actual heads:      {actual_heads}\n"
            f"  New revision(s) to audit for STORE_TABLES impact: {new_files}\n"
            "Audit each new revision (check for column renames, type changes, data backfills, drops, or triggers). "
            "Append a ShardStep to pg_bank_sharding.shard_steps.SHARD_STEPS if template-diff cannot handle it, "
            "then update VERIFIED_UPSTREAM_ALEMBIC_HEADS."
        )


def test_shard_steps_registry_invariants_and_validation() -> None:
    """Verify production SHARD_STEPS is strictly linear and invalid step sequences fail fast."""
    validated = validate_shard_steps(SHARD_STEPS)
    assert latest_shard_schema_version() == len(validated)

    async def _noop(_conn: asyncpg.Connection, _route: BankRoute) -> None:
        return None

    # Contiguous 1..2 succeeds
    s1 = ShardStep(version=1, name="step_one", upstream_revision="rev1", apply=_noop)
    s2 = ShardStep(version=2, name="step_two", upstream_revision="rev2", apply=_noop)
    assert validate_shard_steps((s1, s2)) == (s1, s2)
    assert latest_shard_schema_version((s1, s2)) == 2

    # Starting at 0 or 2 fails
    with pytest.raises(ValueError, match="contiguous starting at 1"):
        validate_shard_steps((ShardStep(version=0, name="zero", upstream_revision="r0", apply=_noop),))
    with pytest.raises(ValueError, match="contiguous starting at 1"):
        validate_shard_steps((ShardStep(version=2, name="two", upstream_revision="r2", apply=_noop),))

    # Gap or duplicate version fails
    with pytest.raises(ValueError, match="contiguous starting at 1"):
        validate_shard_steps((s1, ShardStep(version=3, name="three", upstream_revision="r3", apply=_noop)))
    with pytest.raises(ValueError, match="contiguous starting at 1"):
        validate_shard_steps((s1, ShardStep(version=1, name="dup_ver", upstream_revision="r1", apply=_noop)))

    # Duplicate name, empty name, empty upstream_revision, non-callable apply all fail
    with pytest.raises(ValueError, match="Duplicate ShardStep name"):
        validate_shard_steps((s1, ShardStep(version=2, name="step_one", upstream_revision="r2", apply=_noop)))
    with pytest.raises(ValueError, match="non-empty name"):
        validate_shard_steps((ShardStep(version=1, name="   ", upstream_revision="r1", apply=_noop),))
    with pytest.raises(ValueError, match="upstream_revision"):
        validate_shard_steps((ShardStep(version=1, name="ok", upstream_revision="", apply=_noop),))
    with pytest.raises(TypeError, match="must be callable"):
        validate_shard_steps((ShardStep(version=1, name="ok", upstream_revision="r1", apply="not_fn"),))  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Gate 2: Real PostgreSQL full pg_catalog parity & interleaved evolution tests
# ---------------------------------------------------------------------------


def _create_temp_database(admin_url: str, db_name: str) -> str:
    engine = create_engine(admin_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        with engine.connect() as conn:
            conn.execute(text(f'CREATE DATABASE "{db_name}"'))
    finally:
        engine.dispose()
    return make_url(admin_url).set(database=db_name).render_as_string(hide_password=False)


def _drop_temp_database(admin_url: str, db_name: str) -> None:
    engine = create_engine(admin_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        with engine.connect() as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db_name AND pid <> pg_backend_pid()"
                ),
                {"db_name": db_name},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
    finally:
        engine.dispose()


@pytest.fixture(scope="module")
def pg_server_url() -> Iterator[str]:
    env_url = os.getenv("OMH_TEST_POSTGRES_URL", "").strip()
    if env_url:
        yield env_url
        return

    from hindsight_api.pg0 import EmbeddedPostgres

    pg0 = EmbeddedPostgres(name=f"omh-sharding-parity-test-{os.getpid()}")
    url = asyncio.run(pg0.start())
    try:
        yield url
    finally:
        try:
            asyncio.run(pg0.stop())
        finally:
            try:
                pg0._get_pg0().drop()
            except Exception:
                pass


@pytest.fixture
def pg_db_url(pg_server_url: str) -> Iterator[str]:
    db_name = f"omh_sharding_parity_{uuid.uuid4().hex[:12]}"
    db_url = _create_temp_database(pg_server_url, db_name)
    try:
        yield db_url
    finally:
        _drop_temp_database(pg_server_url, db_name)


def _normalize_index_def(indexdef: str, schema: str, table_name: str, index_name: str) -> str:
    """Normalize index name and table name in ``pg_get_indexdef()`` for structural equality comparison."""
    # Replace index name after INDEX [UNIQUE ] and table name after ON
    s = re.sub(
        r"^(CREATE\s+(?:UNIQUE\s+)?INDEX\s+)(?:\"[^\"]+\"|\S+)(\s+ON\s+)(?:(?:\"[^\"]+\"|\S+)\.)?(?:\"[^\"]+\"|\S+)",
        r"\1<IDX>\2<TABLE>",
        indexdef.strip(),
        flags=re.IGNORECASE,
    )
    return " ".join(s.split())


def _normalize_fk_def(condef: str, prefix: str | None) -> str:
    """Strip shard table prefix from intra-group FK target tables for structural equality comparison."""
    if not prefix:
        return " ".join(condef.split())
    normalized = condef.replace(f'"{prefix}_', '"').replace(f"{prefix}_", "")
    return " ".join(normalized.split())


@pytest.mark.asyncio
async def test_full_pg_catalog_parity_across_all_8_shard_tables(pg_db_url: str) -> None:
    """Verify full pg_catalog structural parity (columns, constraints, indexes, triggers) on all 8 tables."""
    run_migrations_for_schemas(pg_db_url, ["public"], ensure_extensions=True)
    await run_extension_migrations(
        MANIFEST.id,
        version_locations=MIGRATIONS_VERSIONS_DIR,
        schema=MANIFEST.migration_schema,
        database_url=pg_db_url,
    )

    store = RouteStore(ShardingConfig(mode="all_new"))
    conn = await asyncpg.connect(pg_db_url)
    try:
        route = await store.ensure_route(conn, "public", "parity-bank", in_core_banks=False)
        assert route.is_sharded and route.table_prefix is not None
        prefix = route.table_prefix

        await provision_bank_tables(conn, route)

        for logical_table in SHARD_TABLE_ORDER:
            shard_table = f"{prefix}_{logical_table}"

            # 1. Exact column metadata parity (excluding transient reembed column embedding_next)
            col_query = """
                SELECT
                    a.attname AS column_name,
                    format_type(a.atttypid, a.atttypmod) AS full_type,
                    a.attnotnull,
                    a.attgenerated::text AS attgenerated,
                    pg_get_expr(ad.adbin, ad.adrelid) AS default_expr
                FROM pg_attribute a
                JOIN pg_class c ON c.oid = a.attrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                LEFT JOIN pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
                WHERE n.nspname = 'public'
                  AND c.relname = $1
                  AND a.attnum > 0
                  AND NOT a.attisdropped
                ORDER BY a.attname
            """
            tpl_cols = [
                tuple(r)
                for r in await conn.fetch(col_query, logical_table)
                if not (logical_table == "memory_units" and r["column_name"] == "embedding_next")
            ]
            shard_cols = [tuple(r) for r in await conn.fetch(col_query, shard_table)]
            assert shard_cols == tpl_cols, (
                f"Column metadata mismatch on {logical_table} vs {shard_table}:\n"
                f"  template={tpl_cols}\n  shard={shard_cols}"
            )

            # 2. Constraint parity (PK, UNIQUE, CHECK, and intra-group FKs)
            con_query = """
                SELECT
                    con.conname,
                    con.contype::text AS contype,
                    pg_get_constraintdef(con.oid, true) AS condef,
                    ref_cls.relname AS ref_table
                FROM pg_constraint con
                JOIN pg_class c ON c.oid = con.conrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                LEFT JOIN pg_class ref_cls ON ref_cls.oid = con.confrelid
                WHERE n.nspname = 'public'
                  AND c.relname = $1
                  AND con.contype IN ('p', 'u', 'c', 'f')
            """
            tpl_cons = await conn.fetch(con_query, logical_table)
            shard_cons = await conn.fetch(con_query, shard_table)
            shard_con_by_name = {r["conname"]: r for r in shard_cons}

            expected_con_names: set[str] = set()
            for tcon in tpl_cons:
                if tcon["contype"] == "f" and tcon["ref_table"] not in SHARD_STORE_TABLE_SET:
                    # Cross-group FK targeting control-plane tables (e.g. banks) is intentionally omitted.
                    continue
                expected_name = safe_prefixed_ident(prefix, tcon["conname"])
                expected_con_names.add(expected_name)
                assert expected_name in shard_con_by_name, (
                    f"Missing constraint {expected_name!r} (from {tcon['conname']!r}) on {shard_table}"
                )
                scon = shard_con_by_name[expected_name]
                assert scon["contype"] == tcon["contype"]
                if tcon["contype"] == "f":
                    assert _normalize_fk_def(scon["condef"], prefix) == _normalize_fk_def(tcon["condef"], None)
                else:
                    assert " ".join(scon["condef"].split()) == " ".join(tcon["condef"].split())
            assert set(shard_con_by_name) == expected_con_names, (
                f"Unexpected extra constraint(s) on {shard_table}: {sorted(set(shard_con_by_name) - expected_con_names)}"
            )

            # 3. Non-vector index parity (excluding primary keys, per-bank partial vector indexes, reembed artifacts)
            idx_query = """
                SELECT
                    ci.relname AS index_name,
                    ix.indisprimary,
                    ix.indisvalid,
                    am.amname,
                    pg_get_indexdef(ix.indexrelid) AS indexdef
                FROM pg_index ix
                JOIN pg_class t ON t.oid = ix.indrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
                JOIN pg_class ci ON ci.oid = ix.indexrelid
                JOIN pg_am am ON am.oid = ci.relam
                WHERE n.nspname = 'public'
                  AND t.relname = $1
            """
            tpl_idxs = await conn.fetch(idx_query, logical_table)
            shard_idxs = await conn.fetch(idx_query, shard_table)
            shard_idx_by_name = {r["index_name"]: r for r in shard_idxs}

            expected_non_vec_idxs: set[str] = set()
            for tidx in tpl_idxs:
                idx_name = tidx["index_name"]
                if tidx["indisprimary"]:
                    continue
                if idx_name.startswith(("idx_mu_emb_", "hindsight_reembed_todo_")) or tidx["amname"] in _VECTOR_AM_NAMES:
                    continue
                if "embedding_next" in tidx["indexdef"]:
                    continue
                expected_idx_name = safe_prefixed_ident(prefix, idx_name)
                expected_non_vec_idxs.add(expected_idx_name)
                assert expected_idx_name in shard_idx_by_name, (
                    f"Missing index {expected_idx_name!r} (from {idx_name!r}) on {shard_table}"
                )
                sidx = shard_idx_by_name[expected_idx_name]
                assert sidx["indisvalid"] is True, f"Index {expected_idx_name!r} on {shard_table} is INVALID"
                assert _normalize_index_def(sidx["indexdef"], "public", shard_table, expected_idx_name) == (
                    _normalize_index_def(tidx["indexdef"], "public", logical_table, idx_name)
                )

            actual_non_vec_idxs = {
                r["index_name"]
                for r in shard_idxs
                if not r["indisprimary"] and r["amname"] not in _VECTOR_AM_NAMES
            }
            assert actual_non_vec_idxs == expected_non_vec_idxs, (
                f"Unexpected extra non-vector index(es) on {shard_table}: "
                f"{sorted(actual_non_vec_idxs - expected_non_vec_idxs)}"
            )
            if logical_table == "memory_units":
                vec_idxs = [r for r in shard_idxs if r["amname"] in _VECTOR_AM_NAMES and r["indisvalid"]]
                assert len(vec_idxs) == 1, f"Expected 1 valid full-table vector index on {shard_table}, got {vec_idxs}"

            # 4. Non-internal triggers parity (fail if upstream adds a trigger on any STORE_TABLE we don't clone)
            trg_query = """
                SELECT tg.tgname
                FROM pg_trigger tg
                JOIN pg_class t ON t.oid = tg.tgrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = 'public'
                  AND t.relname = $1
                  AND NOT tg.tgisinternal
                ORDER BY tg.tgname
            """
            tpl_trgs = [r["tgname"] for r in await conn.fetch(trg_query, logical_table)]
            shard_trgs = [r["tgname"] for r in await conn.fetch(trg_query, shard_table)]
            assert shard_trgs == tpl_trgs, (
                f"Non-internal trigger drift on {logical_table}: template={tpl_trgs}, shard={shard_trgs}"
            )
    finally:
        await conn.close()
        store.close()


def _run_extension_alembic_to_revision(db_url: str, target_revision: str) -> None:
    """Run pg-bank-sharding extension Alembic to a specific revision (for testing 0001 -> 0002 upgrades)."""
    import hindsight_ext_composite

    env_dir = Path(hindsight_ext_composite.__file__).resolve().parent / "_alembic_env"
    table_name = version_table_name(MANIFEST.id)
    cfg = Config()
    cfg.set_main_option("script_location", str(env_dir).replace("%", "%%"))
    cfg.set_main_option("version_locations", str(MIGRATIONS_VERSIONS_DIR).replace("%", "%%"))
    cfg.set_main_option("sqlalchemy.url", db_url.replace("%", "%%"))
    cfg.set_main_option("path_separator", "os")
    cfg.set_main_option("omh.version_table", table_name)
    cfg.set_main_option("version_table", table_name)
    cfg.set_main_option("omh.target_schema", MANIFEST.migration_schema or "_omh_pg_bank_sharding")
    cfg.set_main_option("target_schema", MANIFEST.migration_schema or "_omh_pg_bank_sharding")
    command.upgrade(cfg, target_revision)


@pytest.mark.asyncio
async def test_interleaved_extension_upgrade_shard_steps_resume_and_separate_db(
    pg_server_url: str,
    pg_db_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test interleaved upgrades: ext-only 0001->0002, multi-step ShardSteps + template-diff,
    mid-way failure resume, born-at-latest new banks, separate route DB, and multi-row alembic_version."""
    route_db_name = f"omh_sharding_route_{uuid.uuid4().hex[:12]}"
    route_db_url = _create_temp_database(pg_server_url, route_db_name)

    try:
        # Phase 1: Core at baseline + extension Alembic at 0001 only (separate routing DB)
        run_migrations_for_schemas(pg_db_url, ["public"], ensure_extensions=True)
        _run_extension_alembic_to_revision(route_db_url, "0001_bank_storage_routes")

        data_conn = await asyncpg.connect(pg_db_url)
        route_conn = await asyncpg.connect(route_db_url)
        store = RouteStore(ShardingConfig(mode="all_new", database_url=route_db_url))
        try:
            # Verify 0001 has no shard_schema_version column yet, and insert two legacy routes
            has_col_0001 = await route_conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
                "WHERE table_schema = '_omh_pg_bank_sharding' "
                "AND table_name = 'bank_storage_routes' AND column_name = 'shard_schema_version')"
            )
            assert has_col_0001 is False

            await route_conn.execute(
                f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix) "
                "VALUES ('public', 'bank-old-1', 'sharded', 'bank_old10001'), "
                "       ('public', 'bank-old-2', 'sharded', 'bank_old20002')"
            )
            r1 = BankRoute("public", "bank-old-1", "sharded", "bank_old10001")
            r2 = BankRoute("public", "bank-old-2", "sharded", "bank_old20002")
            await provision_bank_tables(data_conn, r1)
            await provision_bank_tables(data_conn, r2)

            # Seed real rows + legacy column on old shards (simulating pre-rename historical data)
            for route, val in ((r1, "alpha"), (r2, "beta")):
                docs_tbl = fq_ident("public", f"{route.table_prefix}_documents")
                await data_conn.execute(f"ALTER TABLE {docs_tbl} ADD COLUMN legacy_tag TEXT")
                await data_conn.execute(
                    f"INSERT INTO {docs_tbl} (id, bank_id, original_text, content_hash, legacy_tag) "
                    "VALUES ($1, $2, $3, $4, $5)",
                    f"doc-{val}",
                    route.bank_id,
                    f"hello {val}",
                    f"hash-{val}",
                    f"tag-{val}",
                )

            # Phase 2: Extension-only Alembic upgrade (0001 -> 0002) while core stays unchanged
            await run_extension_migrations(
                MANIFEST.id,
                version_locations=MIGRATIONS_VERSIONS_DIR,
                schema=MANIFEST.migration_schema,
                database_url=route_db_url,
            )
            vers_after_0002 = await route_conn.fetch(
                f"SELECT bank_id, shard_schema_version FROM {ROUTES_TABLE} ORDER BY bank_id"
            )
            assert [(r["bank_id"], r["shard_schema_version"]) for r in vers_after_0002] == [
                ("bank-old-1", 0),
                ("bank-old-2", 0),
            ]

            # Initial reconcile syncs baseline core revision cleanly with zero steps
            synced_base = await reconcile_schema_templates_and_shards(
                data_conn,
                route_conn=route_conn,
                schemas=["public"],
            )
            assert synced_base == 2
            # Re-running with nothing changed is an O(1) no-op
            synced_noop = await reconcile_schema_templates_and_shards(
                data_conn,
                route_conn=route_conn,
                schemas=["public"],
            )
            assert synced_noop == 0

            # Phase 3: Simulate core upgrade + 2 ShardSteps (rename + backfill) + additive template column/index
            await data_conn.execute(
                "ALTER TABLE public.documents ADD COLUMN renamed_tag TEXT, "
                "ADD COLUMN backfilled_label TEXT, ADD COLUMN extra_note TEXT DEFAULT 'ok'"
            )
            await data_conn.execute(
                "CREATE INDEX idx_documents_extra_note ON public.documents (extra_note)"
            )
            await data_conn.execute("UPDATE public.alembic_version SET version_num = 'rev_v1_next'")

            step_calls: list[tuple[int, str]] = []
            fail_once_state = {"should_fail": True}

            async def _step1_rename(conn: asyncpg.Connection, route: BankRoute) -> None:
                step_calls.append((1, route.bank_id))
                docs_tbl = fq_ident(route.tenant_schema, f"{route.table_prefix}_documents")
                has_legacy = await conn.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
                    "WHERE table_schema = $1 AND table_name = $2 AND column_name = 'legacy_tag')",
                    route.tenant_schema,
                    f"{route.table_prefix}_documents",
                )
                if has_legacy:
                    await conn.execute(f"ALTER TABLE {docs_tbl} RENAME COLUMN legacy_tag TO renamed_tag")

            async def _step2_backfill(conn: asyncpg.Connection, route: BankRoute) -> None:
                step_calls.append((2, route.bank_id))
                if route.bank_id == "bank-old-2" and fail_once_state["should_fail"]:
                    fail_once_state["should_fail"] = False
                    raise RuntimeError("transient network drop on bank-old-2 step 2")
                docs_tbl = fq_ident(route.tenant_schema, f"{route.table_prefix}_documents")
                await conn.execute(f"ALTER TABLE {docs_tbl} ADD COLUMN IF NOT EXISTS backfilled_label TEXT")
                await conn.execute(
                    f"UPDATE {docs_tbl} SET backfilled_label = 'migrated:' || COALESCE(renamed_tag, '') "
                    "WHERE backfilled_label IS NULL"
                )

            simulated_steps = (
                ShardStep(version=1, name="rename_legacy_tag", upstream_revision="rev_v1_next", apply=_step1_rename),
                ShardStep(version=2, name="backfill_label", upstream_revision="rev_v1_next", apply=_step2_backfill),
            )

            # New bank created under the new release is born at latest shard_schema_version == 2
            monkeypatch.setattr("pg_bank_sharding.shard_steps.SHARD_STEPS", simulated_steps)
            r_new = await store.ensure_route(route_conn, "public", "bank-new-born", in_core_banks=False)
            assert r_new.is_sharded and r_new.table_prefix is not None
            await provision_bank_tables(data_conn, r_new)
            new_bank_ver = await route_conn.fetchval(
                f"SELECT shard_schema_version FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = 'public' AND bank_id = 'bank-new-born'"
            )
            assert new_bank_ver == 2

            # First reconcile pass: bank-new-born skips steps, bank-old-1 finishes steps 1+2,
            # bank-old-2 persists step 1 then fails on step 2!
            with pytest.raises(RuntimeError, match="transient network drop"):
                await reconcile_schema_templates_and_shards(
                    data_conn,
                    route_conn=route_conn,
                    schemas=["public"],
                    steps=simulated_steps,
                )

            mid_states = await route_conn.fetch(
                f"SELECT bank_id, shard_schema_version, synced_core_revision "
                f"FROM {ROUTES_TABLE} ORDER BY bank_id"
            )
            assert [(r["bank_id"], r["shard_schema_version"], r["synced_core_revision"]) for r in mid_states] == [
                ("bank-new-born", 2, "rev_v1_next"),
                ("bank-old-1", 2, "rev_v1_next"),
                ("bank-old-2", 1, None),
            ]
            # Confirm bank-new-born NEVER ran historical steps
            assert all(bank_id != "bank-new-born" for _, bank_id in step_calls)

            # Retry reconcile: bank-old-1 & bank-new-born do not re-run steps; bank-old-2 resumes directly at step 2
            step_calls.clear()
            resumed_synced = await reconcile_schema_templates_and_shards(
                data_conn,
                route_conn=route_conn,
                schemas=["public"],
                steps=simulated_steps,
            )
            assert resumed_synced == 1
            assert step_calls == [(2, "bank-old-2")]

            # Verify historical data & additive template columns/indexes on both old banks
            for route, val in ((r1, "alpha"), (r2, "beta")):
                docs_tbl = fq_ident("public", f"{route.table_prefix}_documents")
                row = await data_conn.fetchrow(
                    f"SELECT renamed_tag, backfilled_label, extra_note FROM {docs_tbl} WHERE id = $1",
                    f"doc-{val}",
                )
                assert row is not None
                assert row["renamed_tag"] == f"tag-{val}"
                assert row["backfilled_label"] == f"migrated:tag-{val}"
                assert row["extra_note"] == "ok"

                idx_exists = await data_conn.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' "
                    "AND tablename = $1 AND indexname = $2)",
                    f"{route.table_prefix}_documents",
                    safe_prefixed_ident(route.table_prefix or "", "idx_documents_extra_note"),
                )
                assert idx_exists is True

            # Subsequent reconcile is an O(1) no-op
            step_calls.clear()
            assert (
                await reconcile_schema_templates_and_shards(
                    data_conn,
                    route_conn=route_conn,
                    schemas=["public"],
                    steps=simulated_steps,
                )
                == 0
            )
            assert step_calls == []

            # Phase 4: Extension-only ShardStep (v3) while core revision stays unchanged ('rev_v1_next')
            async def _step3_noop_tag(conn: asyncpg.Connection, route: BankRoute) -> None:
                step_calls.append((3, route.bank_id))

            steps_v3 = (
                *simulated_steps,
                ShardStep(version=3, name="ext_only_step", upstream_revision="rev_v1_next", apply=_step3_noop_tag),
            )
            step_calls.clear()
            synced_v3 = await reconcile_schema_templates_and_shards(
                data_conn,
                route_conn=route_conn,
                schemas=["public"],
                steps=steps_v3,
            )
            assert synced_v3 == 3
            assert step_calls == [(3, "bank-new-born"), (3, "bank-old-1"), (3, "bank-old-2")]

            # Phase 5: Tombstone delete resets shard_schema_version to 0, recreation stamps latest (3),
            # and a stale route snapshot referencing the old prefix is safely ignored (no clobber/crash)
            monkeypatch.setattr("pg_bank_sharding.shard_steps.SHARD_STEPS", steps_v3)
            stale_old_route = r_new
            await store.delete_route(route_conn, "public", "bank-new-born")
            deleted_ver = await route_conn.fetchval(
                f"SELECT shard_schema_version FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = 'public' AND bank_id = 'bank-new-born'"
            )
            assert deleted_ver == 0
            assert (
                await sync_route_tables_and_revision(
                    data_conn,
                    stale_old_route,
                    "rev_v1_next",
                    route_conn=route_conn,
                    steps=steps_v3,
                )
                is False
            )
            revived_route = await store.ensure_route(route_conn, "public", "bank-new-born", in_core_banks=False)
            assert revived_route.is_sharded and revived_route.table_prefix != stale_old_route.table_prefix
            revived_ver = await route_conn.fetchval(
                f"SELECT shard_schema_version FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = 'public' AND bank_id = 'bank-new-born'"
            )
            assert revived_ver == 3
            assert (
                await sync_route_tables_and_revision(
                    data_conn,
                    stale_old_route,
                    "rev_v1_next",
                    route_conn=route_conn,
                    steps=steps_v3,
                )
                is False
            )

            # Phase 6: Concurrent two-replica sync on the same bank is serialized by per-bank advisory lock
            # so a newly added step (v4) executes exactly once across both concurrent callers
            concurrent_calls: list[str] = []

            async def _step4_concurrent(conn: asyncpg.Connection, route: BankRoute) -> None:
                concurrent_calls.append(route.bank_id)
                await asyncio.sleep(0.05)

            steps_v4 = (
                *steps_v3,
                ShardStep(version=4, name="concurrent_step", upstream_revision="rev_v1_next", apply=_step4_concurrent),
            )
            data_conn_2 = await asyncpg.connect(pg_db_url)
            route_conn_2 = await asyncpg.connect(route_db_url)
            try:
                res_a, res_b = await asyncio.gather(
                    sync_route_tables_and_revision(
                        data_conn, r1, "rev_v1_next", route_conn=route_conn, steps=steps_v4
                    ),
                    sync_route_tables_and_revision(
                        data_conn_2, r1, "rev_v1_next", route_conn=route_conn_2, steps=steps_v4
                    ),
                )
            finally:
                await route_conn_2.close()
                await data_conn_2.close()
            assert sorted([res_a, res_b]) == [False, True]
            assert concurrent_calls == ["bank-old-1"]
            r1_ver = await route_conn.fetchval(
                f"SELECT shard_schema_version FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = 'public' AND bank_id = 'bank-old-1'"
            )
            assert r1_ver == 4

            # Phase 7: Verify deterministic multi-row alembic_version reading
            assert await _get_core_alembic_revision(data_conn, "public") == "rev_v1_next"
            await data_conn.execute("INSERT INTO public.alembic_version (version_num) VALUES ('aaa_other_branch')")
            assert await _get_core_alembic_revision(data_conn, "public") == "aaa_other_branch,rev_v1_next"
        finally:
            await route_conn.close()
            await data_conn.close()
            store.close()
    finally:
        _drop_temp_database(pg_server_url, route_db_name)
