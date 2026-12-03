"""CI gates for upstream Alembic baseline audit, full pg_catalog parity, and shard evolution."""

from __future__ import annotations

import asyncio
import re
import uuid
from pathlib import Path

import asyncpg
import hindsight_api
import hindsight_ext_composite
import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from _omh_sharding_conftest import migrate_core_and_ext, pg_conn, temp_db
from hindsight_api.engine.schema import STORE_TABLES
from hindsight_api.migrations import run_migrations_for_schemas
from hindsight_ext_composite.migrations import run_extension_migrations, version_table_name

from pg_bank_sharding.ddl import SHARD_STORE_TABLE_SET, SHARD_TABLE_ORDER, provision_bank_tables, safe_prefixed_ident
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.router import ROUTES_TABLE, BankRoute, RouteStore, ShardingConfig, fq_ident
from pg_bank_sharding.shard_steps import (
    SHARD_STEPS,
    VERIFIED_UPSTREAM_ALEMBIC_HEADS,
    ShardRouteInactiveError,
    ShardStep,
    apply_pending_shard_steps,
    initial_shard_schema_version_for_revisions,
    latest_shard_schema_version,
    validate_shard_steps,
)
from pg_bank_sharding.upgrade import _get_core_alembic_revision, reconcile_schema_templates_and_shards, sync_route_tables_and_revision

_VECTOR_AM_NAMES = frozenset({"hnsw", "diskann", "vchordrq", "scann", "ivfflat"})


def _load_upstream_script_directory() -> ScriptDirectory:
    alembic_dir = Path(hindsight_api.__file__).resolve().parent / "alembic"
    assert alembic_dir.is_dir(), f"Upstream Alembic directory not found: {alembic_dir}"
    cfg = Config()
    cfg.set_main_option("script_location", str(alembic_dir).replace("%", "%%"))
    return ScriptDirectory.from_config(cfg)


def test_upstream_store_tables_match_shard_table_order() -> None:
    assert set(SHARD_TABLE_ORDER) == set(STORE_TABLES) and len(SHARD_TABLE_ORDER) == len(STORE_TABLES)


def test_upstream_alembic_heads_match_verified_baseline() -> None:
    script_dir = _load_upstream_script_directory()
    actual_heads = tuple(sorted(script_dir.get_heads()))
    expected_heads = tuple(sorted(VERIFIED_UPSTREAM_ALEMBIC_HEADS))
    if actual_heads != expected_heads:
        rev_to_file = {rev.revision: Path(rev.path).name for rev in script_dir.walk_revisions()}
        baseline_ancestors: set[str] = set()
        for rev_id in expected_heads:
            try:
                baseline_ancestors.update(r.revision for r in script_dir.iterate_revisions(rev_id, "base"))
            except Exception:
                continue
        actual_ancestors = {r.revision for rev_id in actual_heads for r in script_dir.iterate_revisions(rev_id, "base")}
        new_files = [f"{r} ({rev_to_file.get(r, '?')})" for r in sorted(actual_ancestors - baseline_ancestors)]
        pytest.fail(f"Upstream Hindsight Alembic heads changed! Verified={expected_heads}, Actual={actual_heads}, New={new_files}")


def test_shard_steps_registry_invariants_and_validation() -> None:
    validated = validate_shard_steps(SHARD_STEPS)
    assert latest_shard_schema_version() == len(validated)
    known_upstream_revs = {rev.revision for rev in _load_upstream_script_directory().walk_revisions()}
    for step in validated:
        assert step.upstream_revision in known_upstream_revs

    async def _noop(_conn: asyncpg.Connection, _route: BankRoute) -> None:
        return None

    s1 = ShardStep(version=1, name="step_one", upstream_revision="rev1", apply=_noop)
    s2 = ShardStep(version=2, name="step_two", upstream_revision="rev2", apply=_noop)
    assert validate_shard_steps((s1, s2)) == (s1, s2) and latest_shard_schema_version((s1, s2)) == 2

    for bad_seq, exc_cls, pat in (
        ((ShardStep(version=0, name="zero", upstream_revision="r0", apply=_noop),), ValueError, "contiguous starting at 1"),
        ((ShardStep(version=2, name="two", upstream_revision="r2", apply=_noop),), ValueError, "contiguous starting at 1"),
        ((s1, ShardStep(version=3, name="three", upstream_revision="r3", apply=_noop)), ValueError, "contiguous starting at 1"),
        ((s1, ShardStep(version=1, name="dup_ver", upstream_revision="r1", apply=_noop)), ValueError, "contiguous starting at 1"),
        ((s1, ShardStep(version=2, name="step_one", upstream_revision="r2", apply=_noop)), ValueError, "Duplicate ShardStep name"),
        ((ShardStep(version=1, name="   ", upstream_revision="r1", apply=_noop),), ValueError, "non-empty name"),
        ((ShardStep(version=1, name="ok", upstream_revision="", apply=_noop),), ValueError, "upstream_revision"),
        ((ShardStep(version=1, name="ok", upstream_revision="r1", apply="not_fn"),), TypeError, "must be callable"),  # type: ignore[arg-type]
    ):
        with pytest.raises(exc_cls, match=pat):
            validate_shard_steps(bad_seq)

    known_step = ShardStep(version=1, name="known_rev_step", upstream_revision="kbtok1a2b3c4", apply=_noop)
    for revs, expected in (
        (["future_release_rev"], 1),
        (["300fe58170e9"], 0),
        (["300fe58170e9", "native_ext_001"], 0),
        (["kbtok1a2b3c4", "native_ext_001"], 1),
    ):
        assert initial_shard_schema_version_for_revisions(revs, (known_step,)) == expected

    out_of_order_steps = (
        ShardStep(version=1, name="newer_rev_step", upstream_revision="kbtok1a2b3c4", apply=_noop),
        ShardStep(version=2, name="older_rev_step", upstream_revision="300fe58170e9", apply=_noop),
    )
    assert initial_shard_schema_version_for_revisions(["300fe58170e9"], out_of_order_steps) == 0
    assert initial_shard_schema_version_for_revisions(["kbtok1a2b3c4"], out_of_order_steps) == 2


def _normalize_index_def(indexdef: str) -> str:
    s = re.sub(
        r"^(CREATE\s+(?:UNIQUE\s+)?INDEX\s+)(?:\"[^\"]+\"|\S+)(\s+ON\s+)(?:(?:\"[^\"]+\"|\S+)\.)?(?:\"[^\"]+\"|\S+)",
        r"\1<IDX>\2<TABLE>",
        indexdef.strip(),
        flags=re.IGNORECASE,
    )
    return " ".join(s.split())


def _normalize_fk_def(condef: str, prefix: str | None) -> str:
    return " ".join((condef.replace(f'"{prefix}_', '"').replace(f"{prefix}_", "") if prefix else condef).split())


async def test_full_pg_catalog_parity_across_all_8_shard_tables(pg_db_url: str) -> None:
    await migrate_core_and_ext(pg_db_url, ["public"], ensure_extensions=True)
    store = RouteStore(ShardingConfig(mode="all_new"))
    try:
        async with pg_conn(pg_db_url) as conn:
            route = await store.ensure_route(conn, "public", "parity-bank", in_core_banks=False)
            assert route.is_sharded and route.table_prefix is not None
            prefix = route.table_prefix
            await provision_bank_tables(conn, route)

            col_query = (
                "SELECT a.attname AS column_name, format_type(a.atttypid, a.atttypmod) AS full_type, "
                "a.attnotnull, a.attgenerated::text AS attgenerated, pg_get_expr(ad.adbin, ad.adrelid) AS default_expr "
                "FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
                "LEFT JOIN pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum "
                "WHERE n.nspname = 'public' AND c.relname = $1 AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attname"
            )
            con_query = (
                "SELECT con.conname, con.contype::text AS contype, pg_get_constraintdef(con.oid, true) AS condef, ref_cls.relname AS ref_table "
                "FROM pg_constraint con JOIN pg_class c ON c.oid = con.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
                "LEFT JOIN pg_class ref_cls ON ref_cls.oid = con.confrelid WHERE n.nspname = 'public' AND c.relname = $1 AND con.contype IN ('p', 'u', 'c', 'f')"
            )
            idx_query = (
                "SELECT ci.relname AS index_name, ix.indisprimary, ix.indisvalid, am.amname, pg_get_indexdef(ix.indexrelid) AS indexdef "
                "FROM pg_index ix JOIN pg_class t ON t.oid = ix.indrelid JOIN pg_namespace n ON n.oid = t.relnamespace "
                "JOIN pg_class ci ON ci.oid = ix.indexrelid JOIN pg_am am ON am.oid = ci.relam WHERE n.nspname = 'public' AND t.relname = $1"
            )
            trg_query = (
                "SELECT tg.tgname FROM pg_trigger tg JOIN pg_class t ON t.oid = tg.tgrelid JOIN pg_namespace n ON n.oid = t.relnamespace "
                "WHERE n.nspname = 'public' AND t.relname = $1 AND NOT tg.tgisinternal ORDER BY tg.tgname"
            )

            for logical_table in SHARD_TABLE_ORDER:
                shard_table = f"{prefix}_{logical_table}"
                tpl_cols = [
                    tuple(r) for r in await conn.fetch(col_query, logical_table)
                    if not (logical_table == "memory_units" and r["column_name"] == "embedding_next")
                ]
                assert [tuple(r) for r in await conn.fetch(col_query, shard_table)] == tpl_cols

                shard_con_by_name = {r["conname"]: r for r in await conn.fetch(con_query, shard_table)}
                expected_con_names: set[str] = set()
                for tcon in await conn.fetch(con_query, logical_table):
                    if tcon["contype"] == "f" and tcon["ref_table"] not in SHARD_STORE_TABLE_SET:
                        continue
                    expected_name = safe_prefixed_ident(prefix, tcon["conname"])
                    expected_con_names.add(expected_name)
                    scon = shard_con_by_name[expected_name]
                    assert scon["contype"] == tcon["contype"]
                    assert _normalize_fk_def(scon["condef"], prefix if tcon["contype"] == "f" else None) == _normalize_fk_def(tcon["condef"], None)
                assert set(shard_con_by_name) == expected_con_names

                shard_idxs = await conn.fetch(idx_query, shard_table)
                shard_idx_by_name = {r["index_name"]: r for r in shard_idxs}
                expected_non_vec_idxs: set[str] = set()
                for tidx in await conn.fetch(idx_query, logical_table):
                    idx_name = tidx["index_name"]
                    if (
                        tidx["indisprimary"]
                        or idx_name.startswith(("idx_mu_emb_", "hindsight_reembed_todo_"))
                        or tidx["amname"] in _VECTOR_AM_NAMES
                        or "embedding_next" in tidx["indexdef"]
                    ):
                        continue
                    expected_idx_name = safe_prefixed_ident(prefix, idx_name)
                    expected_non_vec_idxs.add(expected_idx_name)
                    sidx = shard_idx_by_name[expected_idx_name]
                    assert sidx["indisvalid"] is True and _normalize_index_def(sidx["indexdef"]) == _normalize_index_def(tidx["indexdef"])

                assert {r["index_name"] for r in shard_idxs if not r["indisprimary"] and r["amname"] not in _VECTOR_AM_NAMES} == expected_non_vec_idxs
                if logical_table == "memory_units":
                    assert len([r for r in shard_idxs if r["amname"] in _VECTOR_AM_NAMES and r["indisvalid"]]) == 1
                assert [r["tgname"] for r in await conn.fetch(trg_query, shard_table)] == [r["tgname"] for r in await conn.fetch(trg_query, logical_table)]
    finally:
        store.close()


def _run_extension_alembic_to_revision(db_url: str, target_revision: str) -> None:
    env_dir = Path(hindsight_ext_composite.__file__).resolve().parent / "_alembic_env"
    table_name = version_table_name(MANIFEST.id)
    schema = MANIFEST.migration_schema or "_omh_pg_bank_sharding"
    cfg = Config()
    for k, v in (
        ("script_location", str(env_dir).replace("%", "%%")),
        ("version_locations", str(MIGRATIONS_VERSIONS_DIR).replace("%", "%%")),
        ("sqlalchemy.url", db_url.replace("%", "%%")),
        ("path_separator", "os"),
        ("omh.version_table", table_name),
        ("version_table", table_name),
        ("omh.target_schema", schema),
        ("target_schema", schema),
    ):
        cfg.set_main_option(k, v)
    command.upgrade(cfg, target_revision)


async def test_interleaved_extension_upgrade_shard_steps_resume_and_separate_db(
    pg_server_url: str, pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    with temp_db(pg_server_url, "omh_sharding_route") as route_db_url:
        run_migrations_for_schemas(pg_db_url, ["public"], ensure_extensions=True)
        _run_extension_alembic_to_revision(route_db_url, "0001_bank_storage_routes")

        store = RouteStore(ShardingConfig(mode="all_new", database_url=route_db_url))
        try:
            async with pg_conn(pg_db_url) as data_conn, pg_conn(route_db_url) as route_conn:
                assert await route_conn.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = '_omh_pg_bank_sharding' "
                    "AND table_name = 'bank_storage_routes' AND column_name = 'shard_schema_version')"
                ) is False

                await route_conn.execute(
                    f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix) "
                    "VALUES ('public', 'bank-old-1', 'sharded', 'bank_old10001'), ('public', 'bank-old-2', 'sharded', 'bank_old20002')"
                )
                r1, r2 = BankRoute("public", "bank-old-1", "sharded", "bank_old10001"), BankRoute("public", "bank-old-2", "sharded", "bank_old20002")
                await provision_bank_tables(data_conn, r1)
                await provision_bank_tables(data_conn, r2)

                for route, val in ((r1, "alpha"), (r2, "beta")):
                    docs_tbl = fq_ident("public", f"{route.table_prefix}_documents")
                    await data_conn.execute(f"ALTER TABLE {docs_tbl} ADD COLUMN legacy_tag TEXT")
                    await data_conn.execute(
                        f"INSERT INTO {docs_tbl} (id, bank_id, original_text, content_hash, legacy_tag) VALUES ($1, $2, $3, $4, $5)",
                        f"doc-{val}", route.bank_id, f"hello {val}", f"hash-{val}", f"tag-{val}",
                    )

                await run_extension_migrations(
                    MANIFEST.id, version_locations=MIGRATIONS_VERSIONS_DIR, schema=MANIFEST.migration_schema, database_url=route_db_url
                )
                assert [(r["bank_id"], r["shard_schema_version"]) for r in await route_conn.fetch(
                    f"SELECT bank_id, shard_schema_version FROM {ROUTES_TABLE} ORDER BY bank_id"
                )] == [("bank-old-1", 0), ("bank-old-2", 0)]

                assert await reconcile_schema_templates_and_shards(data_conn, route_conn=route_conn, schemas=["public"]) == 2
                assert await reconcile_schema_templates_and_shards(data_conn, route_conn=route_conn, schemas=["public"]) == 0

                await data_conn.execute(
                    "ALTER TABLE public.documents ADD COLUMN renamed_tag TEXT, ADD COLUMN backfilled_label TEXT, ADD COLUMN extra_note TEXT DEFAULT 'ok'"
                )
                await data_conn.execute("CREATE INDEX idx_documents_extra_note ON public.documents (extra_note)")
                await data_conn.execute("UPDATE public.alembic_version SET version_num = 'rev_v1_next'")

                step_calls: list[tuple[int, str]] = []
                fail_once_state = {"should_fail": True}

                async def _step1_rename(conn: asyncpg.Connection, route: BankRoute) -> None:
                    step_calls.append((1, route.bank_id))
                    docs_tbl = fq_ident(route.tenant_schema, f"{route.table_prefix}_documents")
                    if await conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 AND column_name = 'legacy_tag')",
                        route.tenant_schema, f"{route.table_prefix}_documents",
                    ):
                        await conn.execute(f"ALTER TABLE {docs_tbl} RENAME COLUMN legacy_tag TO renamed_tag")

                async def _step2_backfill(conn: asyncpg.Connection, route: BankRoute) -> None:
                    step_calls.append((2, route.bank_id))
                    if route.bank_id == "bank-old-2" and fail_once_state["should_fail"]:
                        fail_once_state["should_fail"] = False
                        raise RuntimeError("transient network drop on bank-old-2 step 2")
                    docs_tbl = fq_ident(route.tenant_schema, f"{route.table_prefix}_documents")
                    await conn.execute(f"ALTER TABLE {docs_tbl} ADD COLUMN IF NOT EXISTS backfilled_label TEXT")
                    await conn.execute(f"UPDATE {docs_tbl} SET backfilled_label = 'migrated:' || COALESCE(renamed_tag, '') WHERE backfilled_label IS NULL")

                simulated_steps = (
                    ShardStep(version=1, name="rename_legacy_tag", upstream_revision="rev_v1_next", apply=_step1_rename),
                    ShardStep(version=2, name="backfill_label", upstream_revision="rev_v1_next", apply=_step2_backfill),
                )

                monkeypatch.setattr("pg_bank_sharding.shard_steps.SHARD_STEPS", simulated_steps)
                r_new = await store.ensure_route(route_conn, "public", "bank-new-born", in_core_banks=False, core_conn=data_conn)
                assert r_new.is_sharded and r_new.table_prefix is not None
                await provision_bank_tables(data_conn, r_new)
                assert await route_conn.fetchval(f"SELECT shard_schema_version FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'bank-new-born'") == 2

                with pytest.raises(RuntimeError, match="transient network drop"):
                    await reconcile_schema_templates_and_shards(data_conn, route_conn=route_conn, schemas=["public"], steps=simulated_steps)

                mid_states = await route_conn.fetch(f"SELECT bank_id, shard_schema_version, synced_core_revision FROM {ROUTES_TABLE} ORDER BY bank_id")
                assert [(r["bank_id"], r["shard_schema_version"], r["synced_core_revision"]) for r in mid_states] == [
                    ("bank-new-born", 2, "rev_v1_next"), ("bank-old-1", 2, "rev_v1_next"), ("bank-old-2", 1, None),
                ]
                assert all(bank_id != "bank-new-born" for _, bank_id in step_calls)

                step_calls.clear()
                assert await reconcile_schema_templates_and_shards(data_conn, route_conn=route_conn, schemas=["public"], steps=simulated_steps) == 1
                assert step_calls == [(2, "bank-old-2")]

                for route, val in ((r1, "alpha"), (r2, "beta")):
                    docs_tbl = fq_ident("public", f"{route.table_prefix}_documents")
                    row = await data_conn.fetchrow(f"SELECT renamed_tag, backfilled_label, extra_note FROM {docs_tbl} WHERE id = $1", f"doc-{val}")
                    assert row is not None and (row["renamed_tag"], row["backfilled_label"], row["extra_note"]) == (f"tag-{val}", f"migrated:tag-{val}", "ok")
                    assert await data_conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND tablename = $1 AND indexname = $2)",
                        f"{route.table_prefix}_documents", safe_prefixed_ident(route.table_prefix or "", "idx_documents_extra_note"),
                    ) is True

                step_calls.clear()
                assert await reconcile_schema_templates_and_shards(data_conn, route_conn=route_conn, schemas=["public"], steps=simulated_steps) == 0
                assert step_calls == []

                async def _step3_noop_tag(_conn: asyncpg.Connection, route: BankRoute) -> None:
                    step_calls.append((3, route.bank_id))

                steps_v3 = (*simulated_steps, ShardStep(version=3, name="ext_only_step", upstream_revision="rev_v1_next", apply=_step3_noop_tag))
                step_calls.clear()
                assert await reconcile_schema_templates_and_shards(data_conn, route_conn=route_conn, schemas=["public"], steps=steps_v3) == 3
                assert step_calls == [(3, "bank-new-born"), (3, "bank-old-1"), (3, "bank-old-2")]

                monkeypatch.setattr("pg_bank_sharding.shard_steps.SHARD_STEPS", steps_v3)
                stale_old_route = r_new
                await store.delete_route(route_conn, "public", "bank-new-born")
                assert await route_conn.fetchval(f"SELECT shard_schema_version FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'bank-new-born'") == 0
                assert await sync_route_tables_and_revision(data_conn, stale_old_route, "rev_v1_next", route_conn=route_conn, steps=steps_v3) is False

                revived_route = await store.ensure_route(route_conn, "public", "bank-new-born", in_core_banks=False, core_conn=data_conn)
                assert revived_route.is_sharded and revived_route.table_prefix != stale_old_route.table_prefix
                assert await route_conn.fetchval(f"SELECT shard_schema_version FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'bank-new-born'") == 3
                assert await sync_route_tables_and_revision(data_conn, stale_old_route, "rev_v1_next", route_conn=route_conn, steps=steps_v3) is False

                concurrent_calls: list[str] = []

                async def _step4_concurrent(_conn: asyncpg.Connection, route: BankRoute) -> None:
                    concurrent_calls.append(route.bank_id)
                    await asyncio.sleep(0.05)

                steps_v4 = (*steps_v3, ShardStep(version=4, name="concurrent_step", upstream_revision="rev_v1_next", apply=_step4_concurrent))
                async with pg_conn(pg_db_url) as data_conn_2, pg_conn(route_db_url) as route_conn_2:
                    res_a, res_b = await asyncio.gather(
                        sync_route_tables_and_revision(data_conn, r1, "rev_v1_next", route_conn=route_conn, steps=steps_v4),
                        sync_route_tables_and_revision(data_conn_2, r1, "rev_v1_next", route_conn=route_conn_2, steps=steps_v4),
                    )
                assert sorted([res_a, res_b]) == [False, True] and concurrent_calls == ["bank-old-1"]
                assert await route_conn.fetchval(f"SELECT shard_schema_version FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'bank-old-1'") == 4

                assert await _get_core_alembic_revision(data_conn, "public") == "rev_v1_next"
                await data_conn.execute("INSERT INTO public.alembic_version (version_num) VALUES ('aaa_other_branch')")
                assert await _get_core_alembic_revision(data_conn, "public") == "aaa_other_branch,rev_v1_next"
        finally:
            store.close()


async def test_concurrent_sync_with_create_index_concurrently_does_not_deadlock(pg_db_url: str) -> None:
    await migrate_core_and_ext(pg_db_url, ["public"], ensure_extensions=True)
    store = RouteStore(ShardingConfig(mode="all_new"))
    try:
        async with pg_conn(pg_db_url) as conn_a, pg_conn(pg_db_url) as conn_b:
            route = await store.ensure_route(conn_a, "public", "conc-idx-bank", in_core_banks=False)
            assert route.is_sharded and route.table_prefix is not None
            await provision_bank_tables(conn_a, route)
            await conn_a.execute("ALTER TABLE public.documents ADD COLUMN conc_col TEXT")
            await conn_a.execute("CREATE INDEX idx_documents_conc_col ON public.documents (conc_col)")

            entered_step = asyncio.Event()

            async def _slow_step(_conn: asyncpg.Connection, _r: BankRoute) -> None:
                entered_step.set()
                await asyncio.sleep(0.15)

            steps = (ShardStep(version=1, name="slow_step_before_cic", upstream_revision="rev_cic", apply=_slow_step),)

            async def _replica_b() -> bool:
                await entered_step.wait()
                return await sync_route_tables_and_revision(conn_b, route, "rev_cic", steps=steps, concurrently=True)

            res_a, res_b = await asyncio.gather(
                sync_route_tables_and_revision(conn_a, route, "rev_cic", steps=steps, concurrently=True),
                _replica_b(),
            )
            assert sorted([res_a, res_b]) == [False, True]
            idx_name = safe_prefixed_ident(route.table_prefix, "idx_documents_conc_col")
            assert await conn_a.fetchval(
                "SELECT ix.indisvalid FROM pg_index ix JOIN pg_class ci ON ci.oid = ix.indexrelid "
                "JOIN pg_namespace n ON n.oid = ci.relnamespace WHERE n.nspname = 'public' AND ci.relname = $1",
                idx_name,
            ) is True
    finally:
        store.close()


async def test_populated_shard_missing_search_vector_and_step_migration_not_blocked_by_fts_prepass(
    pg_db_url: str,
) -> None:
    await migrate_core_and_ext(pg_db_url, ["public"], ensure_extensions=True)
    store = RouteStore(ShardingConfig(mode="all_new"))
    try:
        async with pg_conn(pg_db_url) as conn:
            route = await store.ensure_route(conn, "public", "fts-populated-bank", in_core_banks=False)
            assert route.is_sharded and route.table_prefix is not None
            await provision_bank_tables(conn, route)
            shard_mu = fq_ident("public", f"{route.table_prefix}_memory_units")
            await conn.execute(
                f"INSERT INTO {shard_mu} (id, bank_id, text, fact_type) VALUES ($1, $2, 'hello world', 'world')",
                uuid.uuid4(), route.bank_id,
            )
            await conn.execute(f"ALTER TABLE {shard_mu} DROP COLUMN search_vector")
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"], text_search_extension="native") == 1
            assert await conn.fetchval(
                "SELECT udt_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = $1 AND column_name = 'search_vector'",
                f"{route.table_prefix}_memory_units",
            ) == "tsvector"
    finally:
        store.close()


async def test_apply_pending_shard_steps_split_tx_guard_route_deleted_and_missing_alembic_savepoint(
    pg_server_url: str, pg_db_url: str
) -> None:
    with temp_db(pg_server_url, "omh_sharding_guard") as route_db_url:
        await migrate_core_and_ext(pg_db_url, ["public"], ensure_extensions=True, ext_db_url=route_db_url)
        store = RouteStore(ShardingConfig(mode="all_new", database_url=route_db_url))
        try:
            async with pg_conn(pg_db_url) as data_conn, pg_conn(route_db_url) as route_conn:
                route = await store.ensure_route(route_conn, "public", "guard-bank", in_core_banks=False, core_conn=data_conn)
                assert route.is_sharded and route.table_prefix is not None
                await provision_bank_tables(data_conn, route)

                step_runs: list[int] = []

                async def _s1(_conn: asyncpg.Connection, _r: BankRoute) -> None:
                    step_runs.append(1)

                async def _s2(_conn: asyncpg.Connection, _r: BankRoute) -> None:
                    step_runs.append(2)

                steps = (
                    ShardStep(version=1, name="s1", upstream_revision="rev_guard", apply=_s1),
                    ShardStep(version=2, name="s2", upstream_revision="rev_guard", apply=_s2),
                )
                async with data_conn.transaction():
                    with pytest.raises(RuntimeError, match="uncommitted transaction"):
                        await apply_pending_shard_steps(data_conn, route, 0, route_conn=route_conn, steps=steps)
                assert step_runs == []
                assert await route_conn.fetchval(f"SELECT shard_schema_version FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'guard-bank'") == 0

                async def _s1_deletes_route(_conn: asyncpg.Connection, _r: BankRoute) -> None:
                    step_runs.append(1)
                    await store.delete_route(route_conn, "public", "guard-bank")

                delete_steps = (
                    ShardStep(version=1, name="s1_del", upstream_revision="rev_guard", apply=_s1_deletes_route),
                    ShardStep(version=2, name="s2_after_del", upstream_revision="rev_guard", apply=_s2),
                )
                with pytest.raises(ShardRouteInactiveError):
                    await apply_pending_shard_steps(data_conn, route, 0, route_conn=route_conn, steps=delete_steps)
                assert step_runs == [1]

                await data_conn.execute("CREATE SCHEMA no_alembic_schema")
                async with data_conn.transaction():
                    assert await _get_core_alembic_revision(data_conn, "no_alembic_schema") is None
                    assert await data_conn.fetchval("SELECT 42") == 42
        finally:
            store.close()


async def test_multi_tenant_lagging_schema_stamps_tenant_shard_version_not_global_latest(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await migrate_core_and_ext(pg_db_url, ["tenant_a", "tenant_b"], ensure_extensions=True)
    store = RouteStore(ShardingConfig(mode="all_new"))
    try:
        async with pg_conn(pg_db_url) as conn:
            await conn.execute("ALTER TABLE tenant_a.documents ADD COLUMN migrated_note TEXT")
            await conn.execute("UPDATE tenant_a.alembic_version SET version_num = 'rev_c2'")

            applied_on: list[tuple[str, str]] = []

            async def _step_c2(c: asyncpg.Connection, r: BankRoute) -> None:
                applied_on.append((r.tenant_schema, r.bank_id))
                docs_tbl = fq_ident(r.tenant_schema, f"{r.table_prefix}_documents")
                await c.execute(f"ALTER TABLE {docs_tbl} ADD COLUMN IF NOT EXISTS migrated_note TEXT")
                await c.execute(f"UPDATE {docs_tbl} SET migrated_note = 'backfilled' WHERE migrated_note IS NULL")

            c2_steps = (ShardStep(version=1, name="c2_backfill", upstream_revision="rev_c2", apply=_step_c2),)
            monkeypatch.setattr("pg_bank_sharding.shard_steps.SHARD_STEPS", c2_steps)
            assert initial_shard_schema_version_for_revisions(["rev_c2"], c2_steps) == 1
            assert initial_shard_schema_version_for_revisions(["kbtok1a2b3c4"], c2_steps) == 0

            ra = await store.ensure_route(conn, "tenant_a", "bank-a", in_core_banks=False)
            await provision_bank_tables(conn, ra)
            assert await conn.fetchval(f"SELECT shard_schema_version FROM {ROUTES_TABLE} WHERE tenant_schema = 'tenant_a' AND bank_id = 'bank-a'") == 1

            rb = await store.ensure_route(conn, "tenant_b", "bank-b", in_core_banks=False)
            await provision_bank_tables(conn, rb)
            assert await conn.fetchval(f"SELECT shard_schema_version FROM {ROUTES_TABLE} WHERE tenant_schema = 'tenant_b' AND bank_id = 'bank-b'") == 0

            docs_b = fq_ident("tenant_b", f"{rb.table_prefix}_documents")
            await conn.execute(f"INSERT INTO {docs_b} (id, bank_id, original_text, content_hash) VALUES ('doc-b', 'bank-b', 'hi', 'h-b')")
            await reconcile_schema_templates_and_shards(conn, schemas=["tenant_b"], steps=c2_steps)
            assert applied_on == []

            await conn.execute("ALTER TABLE tenant_b.documents ADD COLUMN migrated_note TEXT")
            await conn.execute("UPDATE tenant_b.alembic_version SET version_num = 'rev_c2'")
            assert await reconcile_schema_templates_and_shards(conn, schemas=["tenant_b"], steps=c2_steps) == 1
            assert applied_on == [("tenant_b", "bank-b")]
            assert await conn.fetchval(f"SELECT migrated_note FROM {docs_b} WHERE id = 'doc-b'") == "backfilled"
            assert await conn.fetchval(f"SELECT shard_schema_version FROM {ROUTES_TABLE} WHERE tenant_schema = 'tenant_b' AND bank_id = 'bank-b'") == 1
    finally:
        store.close()
