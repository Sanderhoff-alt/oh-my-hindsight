"""Focused real-PG regressions adapted from the issue 26 reviewer repros."""
import asyncio
import json
from dataclasses import replace

import asyncpg
import pytest
from hindsight_api.config import HindsightConfig
from hindsight_api.engine.memories import get_memories
from hindsight_api.models import RequestContext

from pg_bank_sharding.coordination import FENCE, SLOTS, operation_frame, session_lock
from pg_bank_sharding.ddl import _advisory_key
from pg_bank_sharding.promotion import Promotion, decode
from pg_bank_sharding.router import ROUTES_TABLE
from conftest import managed_engine, migrate_core_and_ext, pg_conn
from test_online_promotion import prepare_job


async def setup(db_url, monkeypatch):
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION', 'false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS', '0')
    await migrate_core_and_ext(db_url, dim=384)


async def stop_worker(store):
    store._promotion_stopping = True
    if store._promotion_task:
        store._promotion_task.cancel()
        await asyncio.gather(store._promotion_task, return_exceptions=True)
        store._promotion_task = None


async def test_fk_only_migration_rejects_stale_certificate_then_native_delete(pg_db_url, monkeypatch):
    await setup(pg_db_url, monkeypatch)
    async with managed_engine(pg_db_url, mode='none') as mem:
        rc = RequestContext(internal=True)
        await mem.retain_batch_async('promote', [{'content': 'Alice builds rockets.'}], document_id='doc', request_context=rc)
        async with pg_conn(pg_db_url) as conn:
            # Reenact the native chunk FK migration, not a complete Alembic downgrade.
            await conn.execute('ALTER TABLE memory_units DROP CONSTRAINT memory_units_chunk_fkey')
            await conn.execute('ALTER TABLE memory_units ADD CONSTRAINT memory_units_chunk_fkey FOREIGN KEY(chunk_id) REFERENCES chunks(chunk_id) ON DELETE SET NULL')
            job = await prepare_job(get_memories(), conn)
            await job.copy_and_verify(conn)
            await conn.execute('ALTER TABLE documents ADD CONSTRAINT promotion_check CHECK(length(original_text)>=0) NOT VALID')
            with pytest.raises(RuntimeError, match='Schema changed'):
                await job.cutover(conn)
            await conn.execute('ALTER TABLE documents DROP CONSTRAINT promotion_check')
            before = await conn.fetchval("SELECT count(*) FROM memory_units WHERE bank_id='promote'")
            assert before > 0
            with pytest.raises(RuntimeError, match='rollback control'):
                async with conn.transaction():
                    await conn.execute("DELETE FROM chunks WHERE bank_id='promote'")
                    assert await conn.fetchval("SELECT count(*) FROM memory_units WHERE bank_id='promote'") == before
                    assert await conn.fetchval("SELECT count(*) FROM memory_units WHERE bank_id='promote' AND chunk_id IS NOT NULL") == 0
                    raise RuntimeError('rollback control')
            await conn.execute('ALTER TABLE memory_units DROP CONSTRAINT memory_units_chunk_fkey')
            await conn.execute('ALTER TABLE memory_units ADD CONSTRAINT memory_units_chunk_fkey FOREIGN KEY(chunk_id) REFERENCES chunks(chunk_id) ON DELETE CASCADE')
            with pytest.raises(RuntimeError, match='rollback control'):
                async with conn.transaction():
                    await conn.execute("DELETE FROM chunks WHERE bank_id='promote'")
                    await conn.execute(f'DELETE FROM {job.tables["chunks"].relation(True)}')
                    assert await conn.fetchval("SELECT count(*) FROM memory_units WHERE bank_id='promote'") == 0
                    assert await conn.fetchval(f'SELECT count(*) FROM {job.tables["memory_units"].relation(True)}') == before
                    raise RuntimeError('rollback control')
            assert job.progress['schema_signature'] != await job.schema_signature(conn)
            with pytest.raises(RuntimeError, match='Schema changed'):
                await job.cutover(conn)
            assert await conn.fetchval(f"SELECT backend FROM {ROUTES_TABLE} WHERE bank_id='promote'") == 'shared'
            await job.abort(conn, 'retry after core migration')
            assert await conn.fetchval('SELECT to_regclass($1)', job.tables['memory_units'].relation(True)) is None
        result = await Promotion(get_memories()).run('promote')
        assert result['backend'] == 'sharded'
        async with pg_conn(pg_db_url) as conn:
            relation = f'public.{result["table_prefix"]}_memory_units'
            assert await conn.fetchval("""SELECT confdeltype::text FROM pg_constraint
                WHERE conrelid=$1::regclass AND contype='f' AND confrelid=$2::regclass""",
                relation, f'public.{result["table_prefix"]}_chunks') == 'c'
            with pytest.raises(RuntimeError, match='rollback control'):
                async with conn.transaction():
                    await conn.execute(f'DELETE FROM public.{result["table_prefix"]}_chunks')
                    assert await conn.fetchval(f'SELECT count(*) FROM {relation}') == 0
                    raise RuntimeError('rollback control')
        await mem.delete_document(bank_id='promote', document_id='doc', request_context=rc)
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval(f'SELECT count(*) FROM public.{result["table_prefix"]}_memory_units') == 0
            assert await conn.fetchval('SELECT count(*) FROM _omh_pg_bank_sharding.promotion_deltas') == 0
            assert await conn.fetchval("SELECT count(*) FROM pg_trigger WHERE tgname='omh_promotion_capture'") == 0


def plan_nodes(plan):
    yield plan
    for child in plan.get('Plans', []):
        yield from plan_nodes(child)


async def test_popular_entity_stats_no_fanout_and_typed_key_indexes(pg_db_url, monkeypatch):
    await setup(pg_db_url, monkeypatch)
    async with managed_engine(pg_db_url, mode='none') as mem:
        await mem.retain_batch_async('promote', [{'content': 'Alice builds rockets.'}], document_id='doc', request_context=RequestContext(internal=True))
        async with pg_conn(pg_db_url) as conn:
            entity = await conn.fetchval("SELECT id FROM entities WHERE bank_id='promote' LIMIT 1")
            await conn.execute("INSERT INTO memory_units(bank_id,text,fact_type) SELECT 'promote','indexed fact','world' FROM generate_series(1,50001)")
            await conn.execute("INSERT INTO unit_entities(unit_id,entity_id) SELECT id,$1 FROM memory_units WHERE bank_id='promote' ON CONFLICT DO NOTHING", entity)
            await conn.execute("""INSERT INTO memory_links(from_unit_id,to_unit_id,link_type,bank_id)
                SELECT f.id,t.id,'temporal','promote'
                FROM (SELECT id FROM memory_units WHERE bank_id='promote' ORDER BY id LIMIT 250) f
                CROSS JOIN (SELECT id FROM memory_units WHERE bank_id='promote' ORDER BY id LIMIT 200 OFFSET 250) t
                ON CONFLICT DO NOTHING""")
            await conn.execute('ALTER TABLE chunks DROP CONSTRAINT chunks_document_fkey')
            await conn.execute('ALTER TABLE chunks ADD CONSTRAINT chunks_document_fkey FOREIGN KEY(document_id,bank_id) REFERENCES documents(id,bank_id) ON DELETE CASCADE ON UPDATE CASCADE')
            await conn.execute("INSERT INTO documents(id,bank_id,original_text) VALUES('key-old','promote','key change')")
            await conn.execute("INSERT INTO chunks(chunk_id,document_id,bank_id,chunk_index,chunk_text) VALUES('key-chunk','key-old','promote',0,'key change')")
            job = await prepare_job(get_memories(), conn)
            await conn.execute('DELETE FROM _omh_pg_bank_sharding.promotion_deltas')
            await conn.execute('UPDATE entities SET mention_count=mention_count+1,last_seen=clock_timestamp() WHERE id=$1', entity)
            assert await conn.fetchval("SELECT count(*) FROM _omh_pg_bank_sharding.promotion_deltas WHERE table_name='entities'") == 2
            assert await conn.fetchval("SELECT count(*) FROM _omh_pg_bank_sharding.promotion_deltas WHERE table_name<>'entities'") == 0
            await conn.execute("UPDATE documents SET id='key-new' WHERE id='key-old' AND bank_id='promote'")
            assert await conn.fetchval("SELECT count(*) FROM _omh_pg_bank_sharding.promotion_deltas WHERE table_name='chunks'") >= 3
            async with conn.transaction(isolation='repeatable_read'):
                await job.consume(conn)
            assert await conn.fetchval(f"SELECT document_id FROM {job.tables['chunks'].relation(True)} WHERE chunk_id='key-chunk'") == 'key-new'
            selected = {}
            for name in ('memory_units', 'unit_entities', 'memory_links'):
                t = job.tables[name]
                await conn.execute(f'ANALYZE {t.relation()}')
                key = decode(await conn.fetchval(f'SELECT {t.key()} FROM {t.relation()} s LIMIT 1'))
                selected[name] = [key]
                plan = decode(await conn.fetchval(
                    f'EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) SELECT * FROM {t.relation()} s WHERE {t.match("s", "$1")}',
                    json.dumps([key])))[0]['Plan']
                scans = [n for n in plan_nodes(plan) if n.get('Relation Name') == name]
                assert scans and all(n['Node Type'] != 'Seq Scan' for n in scans), plan
                assert any('Index Name' in n for n in plan_nodes(plan)), plan
                assert plan['Shared Hit Blocks'] < 100, plan
                print(f'{name}: {[n["Index Name"] for n in plan_nodes(plan) if "Index Name" in n]}, {plan["Shared Hit Blocks"]} buffer hits')
            async with conn.transaction(isolation='repeatable_read'):
                await job.reconcile(conn, selected)
            # Native expression key must match NULL and must distinguish the zero-UUID sentinel.
            links = job.tables['memory_links']
            key = selected['memory_links'][0]
            assert key['entity_id'] is None
            first_page = await job.key_page(conn, links, None, union=False)
            second_page = await job.key_page(conn, links, first_page[-1], union=False)
            assert first_page and second_page and any(k['entity_id'] is None for k in first_page)
            assert not ({json.dumps(k, sort_keys=True) for k in first_page} & {json.dumps(k, sort_keys=True) for k in second_page})
            assert await conn.fetchval(f'SELECT count(*) FROM {links.relation(True)} s WHERE {links.match("s", "$1")}', json.dumps([key])) == 1
            sentinel_key = {**key, 'entity_id': '00000000-0000-0000-0000-000000000000'}
            assert await conn.fetchval(f'SELECT count(*) FROM {links.relation(True)} s WHERE {links.match("s", "$1")}', json.dumps([sentinel_key])) == 0
            await conn.execute("INSERT INTO entities(id,bank_id,canonical_name) VALUES('00000000-0000-0000-0000-000000000000','promote','sentinel')")
            await conn.execute("UPDATE memory_links SET entity_id='00000000-0000-0000-0000-000000000000' WHERE from_unit_id=$1 AND to_unit_id=$2 AND link_type=$3 AND entity_id IS NULL",
                               key['from_unit_id'], key['to_unit_id'], key['link_type'])
            async with conn.transaction(isolation='repeatable_read'):
                await job.consume(conn)
            assert await conn.fetchval(f'SELECT count(*) FROM {links.relation(True)} s WHERE {links.match("s", "$1")}', json.dumps([key])) == 0
            assert await conn.fetchval(f'SELECT count(*) FROM {links.relation(True)} s WHERE {links.match("s", "$1")}', json.dumps([sentinel_key])) == 1
            await conn.execute('DELETE FROM _omh_pg_bank_sharding.promotion_deltas')
            await conn.execute('DELETE FROM entities WHERE id=$1', entity)
            assert await conn.fetchval("SELECT count(*) FROM _omh_pg_bank_sharding.promotion_deltas WHERE table_name='unit_entities'") > 50000
            await job.abort(conn, 'focused index/capture regression complete')


async def test_parallel_direct_probes_and_nested_counts_reuse_normal_pool(pg_db_url, monkeypatch):
    await setup(pg_db_url, monkeypatch)
    async with managed_engine(pg_db_url, mode='none'):
        store = get_memories()
        await stop_worker(store)
        pool = await store._ensure_coord_pool()
        conns = await asyncio.gather(*(asyncpg.connect(pg_db_url) for _ in range(32)))
        try:
            assert await asyncio.gather(*(store.is_sharded_on_conn(c, 'public', f'direct-{n}') for n, c in enumerate(conns))) == [False] * 32
            assert await asyncio.gather(*(store.capped_memory_counts(conn=c, schema='public', bank_id=f'direct-{n}', fact_types=['world'], cap=10) for n, c in enumerate(conns))) == [{'world': 0}] * 32
            assert pool.get_max_size() == 32 and pool.get_idle_size() == pool.get_size()
        finally:
            await asyncio.gather(*(c.close() for c in conns))
        assert operation_frame.get() is None


async def test_direct_nested_failure_cancel_and_caller_commit_lifetimes(pg_db_url, monkeypatch):
    from hindsight_api.engine.memories.postgres import PostgresMemories
    await setup(pg_db_url, monkeypatch)
    async with managed_engine(pg_db_url, mode='none'):
        store = get_memories()
        await stop_worker(store)
        async with pg_conn(pg_db_url) as caller, pg_conn(pg_db_url) as fence:
            async with caller.transaction():
                await caller.execute("INSERT INTO banks(bank_id) VALUES('direct')")
                assert await store.is_sharded_on_conn(caller, 'public', 'direct') is False
                with pytest.raises(TimeoutError):
                    async with session_lock(fence, FENCE, _advisory_key('public', 'direct'), budget=.08):
                        pass
            async with session_lock(fence, FENCE, _advisory_key('public', 'direct'), budget=.08):
                pass
            entered = asyncio.Event()
            block = asyncio.Event()
            fail = False
            async def nested(self, *args, **kwargs):
                frame = operation_frame.get()
                assert frame and len(frame.leases) == 1
                assert await self.is_sharded_on_conn(kwargs['conn'], kwargs['schema'], kwargs['bank_id']) is False
                assert len(frame.leases) == 1
                entered.set()
                if fail:
                    raise RuntimeError('nested direct failure')
                await block.wait()
            monkeypatch.setattr(PostgresMemories, 'capped_memory_counts', nested)
            task = asyncio.create_task(store.capped_memory_counts(conn=caller, schema='public', bank_id='direct', fact_types=['world'], cap=10))
            await asyncio.wait_for(entered.wait(), 5)
            with pytest.raises(TimeoutError):
                async with session_lock(fence, FENCE, _advisory_key('public', 'direct'), budget=.08):
                    pass
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            fail = True
            with pytest.raises(RuntimeError, match='nested direct failure'):
                await store.capped_memory_counts(conn=caller, schema='public', bank_id='direct', fact_types=['world'], cap=10)
            async with session_lock(fence, FENCE, _advisory_key('public', 'direct'), budget=.08):
                pass
            pool = await store._ensure_coord_pool()
            assert pool.get_size() == pool.get_idle_size()


async def test_direct_store_entity_buffer_outlives_coroutine_frame(pg_db_url, monkeypatch):
    await setup(pg_db_url, monkeypatch)
    async with managed_engine(pg_db_url, mode='none') as mem:
        await mem.retain_batch_async('buffered', [{'content': 'Alice builds rockets.'}], document_id='doc', request_context=RequestContext(internal=True))
        store = get_memories()
        backend = await mem._get_backend()
        resolver = store.create_entity_resolver(backend=backend)
        async with backend.acquire() as conn, pg_conn(pg_db_url) as fence:
            await store.resolve_entities(entity_resolver=resolver, conn=conn, bank_id='buffered',
                unit_ids=['buffer-only'], sentences=['Direct store buffered entity'], context='context',
                fact_dates=[None], llm_entities=[[{'text': 'DirectStoreBuffered'}]])
            assert operation_frame.get() is None and resolver._pending_stats
            with pytest.raises(TimeoutError):
                async with session_lock(fence, FENCE, _advisory_key('public', 'buffered'), budget=.08):
                    pass
            await resolver.flush_pending_stats(conn=conn)
            assert not resolver._buffer_leases and not resolver._pending_stats
            async with session_lock(fence, FENCE, _advisory_key('public', 'buffered'), budget=.08):
                pass


async def test_positional_schema_planner_tombstone_and_transaction_visibility(pg_db_url, monkeypatch):
    from pg_bank_sharding._seams import _sharded_plan_bank_vector_indexes
    await setup(pg_db_url, monkeypatch)
    await migrate_core_and_ext(pg_db_url, schemas=('tenant_review',), dim=384)
    async with managed_engine(pg_db_url, mode='none'):
        store = get_memories()
        async with pg_conn(pg_db_url) as caller, pg_conn(pg_db_url) as fence:
            await caller.execute("INSERT INTO public.banks(bank_id) VALUES('same-bank')")
            await caller.execute("INSERT INTO tenant_review.banks(bank_id) VALUES('same-bank')")
            async with session_lock(fence, FENCE, _advisory_key('public', 'same-bank')):
                assert await store.is_sharded_on_conn(conn=caller, schema='tenant_review', bank_id='same-bank') is False
                assert await store.is_sharded_on_conn(caller, 'tenant_review', 'same-bank') is False
                plan = await _sharded_plan_bank_vector_indexes(caller, 'tenant_review', 'same-bank')
                assert plan.bank_id == 'same-bank'
            await caller.execute("DELETE FROM public.banks WHERE bank_id='same-bank'")
            await store._route_store.delete_route(caller, 'public', 'same-bank')
            async with caller.transaction():
                await caller.execute("INSERT INTO tenant_review.banks(bank_id) VALUES('uncommitted')")
                await store._route_store.delete_route(caller, 'tenant_review', 'uncommitted')
                assert await store.is_sharded_on_conn(caller, 'tenant_review', 'uncommitted') is False
                assert await store.is_sharded_on_conn(caller, 'tenant_review', 'same-bank') is False
                assert (await _sharded_plan_bank_vector_indexes(caller, 'tenant_review', 'same-bank')).bank_id == 'same-bank'


async def test_concurrent_automatic_capacity_reservation_and_slot_release(pg_db_url, monkeypatch):
    await setup(pg_db_url, monkeypatch)
    async with managed_engine(pg_db_url, mode='none'):
        store = get_memories()
        await stop_worker(store)
        store._sharding_config = replace(store._sharding_config, max_concurrent_migrations=2, max_sharded_banks=1)
        async with pg_conn(pg_db_url) as conn:
            await conn.execute("INSERT INTO banks(bank_id) VALUES('cap-a'),('cap-b')")
        entered = asyncio.Event()
        release = asyncio.Event()
        async def paused(self, conn):
            entered.set()
            await release.wait()
            raise RuntimeError('reservation failure')
        monkeypatch.setattr(Promotion, 'prepare', paused)
        for cancel in (False, True):
            entered.clear()
            tasks = [asyncio.create_task(Promotion(store).run(b, automatic=True)) for b in ('cap-a', 'cap-b')]
            await asyncio.wait_for(entered.wait(), 5)
            done, pending = await asyncio.wait(tasks, timeout=5, return_when=asyncio.FIRST_COMPLETED)
            assert len(done) == len(pending) == 1
            with pytest.raises(ValueError, match='capacity'):
                await done.pop()
            winner = pending.pop()
            async with pg_conn(pg_db_url) as conn:
                assert await conn.fetchval(f'SELECT count(*) FROM {ROUTES_TABLE} WHERE promotion_prefix IS NOT NULL') == 1
                bank = await conn.fetchval(f'SELECT bank_id FROM {ROUTES_TABLE} WHERE promotion_prefix IS NOT NULL')
            if cancel:
                winner.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await winner
            else:
                release.set()
                with pytest.raises(RuntimeError, match='reservation failure'):
                    await winner
                release.clear()
            async with pg_conn(pg_db_url) as conn:
                for slot in (0, 1):
                    async with session_lock(conn, SLOTS, slot, budget=.1):
                        pass
            if cancel:
                assert (await Promotion(store).run(bank))['migration_state'] == 'failed'
            async with pg_conn(pg_db_url) as conn:
                assert await conn.fetchval(f'SELECT count(*) FROM {ROUTES_TABLE} WHERE promotion_prefix IS NOT NULL') == 0
                assert not await conn.fetchval("SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname LIKE 'bank_%_memory_units')")


async def test_separate_routing_and_migration_urls_reject_before_artifacts(pg_db_url, pg_server_url, monkeypatch):
    from sqlalchemy.engine import make_url
    from conftest import temp_db
    await setup(pg_db_url, monkeypatch)
    async with managed_engine(pg_db_url, mode='none'):
        store = get_memories()
        await stop_worker(store)
        original = store._sharding_config
        with temp_db(pg_server_url, prefix='omh26_other') as other:
            store._sharding_config = replace(original, database_url=other)
            with pytest.raises(ValueError, match='same database'):
                await Promotion(store).run('missing')
            store._sharding_config = original
            for variable in ('EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL', 'HINDSIGHT_API_MIGRATION_DATABASE_URL'):
                monkeypatch.setenv(variable, other)
                with pytest.raises(ValueError, match='same database'):
                    await Promotion(store).run('missing')
                monkeypatch.delenv(variable)
        equivalent = make_url(pg_db_url).update_query_dict({'application_name': 'omh26'}).render_as_string(hide_password=False)
        store._sharding_config = replace(original, database_url=equivalent)
        monkeypatch.setenv('EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL', equivalent)
        assert await Promotion(store).validate()
        store._sharding_config = replace(original, route_cache_ttl_seconds=1)
        with pytest.raises(ValueError, match='TTL 0'):
            await Promotion(store).run('missing')
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval(f'SELECT count(*) FROM {ROUTES_TABLE}') == 0
            assert not await conn.fetchval("SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname LIKE 'bank_%_memory_units')")


async def test_delete_and_cli_rename_overlap_active_copy_owner(pg_db_url, monkeypatch):
    import pg_bank_sharding.coordination as coordination
    from pg_bank_sharding.cli import run_sharded_rename_bank
    await setup(pg_db_url, monkeypatch)
    monkeypatch.setattr(coordination, 'LOCK_BUDGET', .15)
    async with managed_engine(pg_db_url, mode='none') as mem:
        rc = RequestContext(internal=True)
        await mem.retain_batch_async('lifecycle', [{'content': 'Alice builds rockets.'}], document_id='doc', request_context=rc)
        store = get_memories()
        entered, release = asyncio.Event(), asyncio.Event()
        original = Promotion.copy_and_verify
        async def paused(self, conn):
            entered.set()
            await release.wait()
            await original(self, conn)
        monkeypatch.setattr(Promotion, 'copy_and_verify', paused)
        task = asyncio.create_task(Promotion(store).run('lifecycle'))
        await asyncio.wait_for(entered.wait(), 5)
        try:
            with pytest.raises(TimeoutError):
                await run_sharded_rename_bank(pg_db_url, 'public', 'lifecycle', 'renamed', dry_run=False)
            with pytest.raises(TimeoutError):
                await mem.delete_bank('lifecycle', delete_bank_profile=True, request_context=rc)
            async with pg_conn(pg_db_url) as conn:
                assert await conn.fetchval(f"SELECT backend FROM {ROUTES_TABLE} WHERE bank_id='lifecycle'") == 'shared'
                assert await conn.fetchval("SELECT count(*) FROM documents WHERE bank_id='lifecycle'") == 1
        finally:
            release.set()
            result = await asyncio.wait_for(task, 15)
        assert result['backend'] == 'sharded'
        await run_sharded_rename_bank(pg_db_url, 'public', 'lifecycle', 'renamed', dry_run=False)
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval(f"SELECT backend FROM {ROUTES_TABLE} WHERE bank_id='renamed'") == 'sharded'
            assert await conn.fetchval(f"SELECT count(*) FROM public.{result['table_prefix']}_documents WHERE bank_id='renamed'") == 1
        await mem.delete_bank('renamed', delete_bank_profile=True, request_context=rc)
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval('SELECT to_regclass($1)', f"public.{result['table_prefix']}_memory_units") is None
            assert await conn.fetchval('SELECT count(*) FROM _omh_pg_bank_sharding.promotion_deltas') == 0
            assert await conn.fetchval("SELECT count(*) FROM pg_trigger WHERE tgname='omh_promotion_capture'") == 0


async def test_cli_rename_retry_and_delete_during_deferred_cutover(pg_db_url, monkeypatch):
    import pg_bank_sharding.promotion as promotion
    from pg_bank_sharding.cli import RenameBankError, run_sharded_rename_bank
    await setup(pg_db_url, monkeypatch)
    monkeypatch.setattr(promotion, 'CUTOVER_BUDGET', .08)
    async with managed_engine(pg_db_url, mode='none') as mem:
        rc = RequestContext(internal=True)
        await mem.retain_batch_async('deferred', [{'content': 'Alice builds rockets.'}], document_id='doc', request_context=rc)
        store = get_memories()
        ready, advance = asyncio.Event(), asyncio.Event()
        original = Promotion.copy_and_verify
        async def paused(self, conn):
            await original(self, conn)
            ready.set()
            await advance.wait()
        monkeypatch.setattr(Promotion, 'copy_and_verify', paused)
        task = asyncio.create_task(Promotion(store).run('deferred'))
        await asyncio.wait_for(ready.wait(), 10)
        async with store.operation():
            async with store._scoped_bank_route('deferred'):
                pass
            advance.set()
            result = await asyncio.wait_for(task, 10)
        assert result['deferred'] and result['backend'] == 'shared'
        async with pg_conn(pg_db_url) as conn:
            prefix = await conn.fetchval(f"SELECT promotion_prefix FROM {ROUTES_TABLE} WHERE bank_id='deferred'")
            assert await conn.fetchval("SELECT count(*) FROM documents WHERE bank_id='deferred'") == 1
        with pytest.raises(RenameBankError, match='retry later'):
            await run_sharded_rename_bank(pg_db_url, 'public', 'deferred', 'renamed', dry_run=False)
        await mem.delete_bank('deferred', delete_bank_profile=True, request_context=rc)
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval('SELECT to_regclass($1)', f'public.{prefix}_memory_units') is None
            assert await conn.fetchval("SELECT count(*) FROM banks WHERE bank_id IN ('deferred','renamed')") == 0
            assert await conn.fetchval('SELECT count(*) FROM _omh_pg_bank_sharding.promotion_deltas') == 0
            assert await conn.fetchval("SELECT count(*) FROM pg_trigger WHERE tgname='omh_promotion_capture'") == 0
            assert not await conn.fetchval(f'SELECT EXISTS(SELECT 1 FROM {ROUTES_TABLE} WHERE promotion_prefix IS NOT NULL)')


async def test_eighty_bank_aggregates_and_parallel_leases(pg_db_url, monkeypatch):
    await setup(pg_db_url, monkeypatch)
    async with managed_engine(pg_db_url, mode='none') as mem:
        store = get_memories()
        backend = await mem._get_backend()
        banks = [f'aggregate-{n:03}' for n in range(80)]
        async with pg_conn(pg_db_url) as conn:
            await conn.executemany('INSERT INTO banks(bank_id) VALUES($1)', [(b,) for b in banks])
            await conn.executemany("INSERT INTO memory_units(bank_id,text,fact_type) VALUES($1,'fact','world')", [(b,) for b in banks])
        async with backend.acquire() as conn:
            assert await store.bank_fact_counts(conn=conn, fq_table=None, bank_ids=banks) == {b: 1 for b in banks}
            assert len(await store.bank_page_rows(conn=conn, fq_table=None, bank_ids=banks, sql_owned=banks)) == 80
            assert len(await store.list_bank_rows(conn=conn, fq_table=None, where_clause="WHERE b.kind='memory'", params=[])) == 80
            assert await store.count_consolidation_backlog(conn=conn, schema='public', per_bank=False) == {None: 80}
        async with store.operation() as frame:
            async def acquire(bank):
                async with store._scoped_bank_route(bank):
                    assert operation_frame.get() is frame
            await asyncio.wait_for(asyncio.gather(*(acquire(b) for b in banks)), 10)
            assert len(frame.leases) == 80
            assert len({id(lease.conn) for lease in frame.leases.values()}) == 1
            async with pg_conn(pg_db_url) as fence:
                for bank in (banks[0], banks[-1]):
                    assert not await fence.fetchval('SELECT pg_try_advisory_lock($1,$2)', FENCE, _advisory_key('public', bank))
        async with pg_conn(pg_db_url) as fence:
            for bank in banks:
                async with session_lock(fence, FENCE, _advisory_key('public', bank), budget=.1):
                    pass


async def test_cli_pinned_shared_cancels_running_copy(pg_db_url, monkeypatch):
    from pg_bank_sharding.cli import _set_policy
    await setup(pg_db_url, monkeypatch)
    async with managed_engine(pg_db_url, mode='none') as mem:
        await mem.retain_batch_async('policy-review', [{'content': 'Alice builds rockets.'}], document_id='doc', request_context=RequestContext(internal=True))
        store = get_memories()
        entered, release = asyncio.Event(), asyncio.Event()
        original = Promotion.copy_and_verify
        async def paused(self, conn):
            entered.set()
            await release.wait()
            await original(self, conn)
        monkeypatch.setattr(Promotion, 'copy_and_verify', paused)
        task = asyncio.create_task(Promotion(store).run('policy-review'))
        await asyncio.wait_for(entered.wait(), 10)
        await _set_policy(HindsightConfig.from_env(), 'policy-review', 'public', 'pinned_shared')
        release.set()
        with pytest.raises(RuntimeError):
            await asyncio.wait_for(task, 10)
        async with pg_conn(pg_db_url) as conn:
            row = await conn.fetchrow(f"SELECT * FROM {ROUTES_TABLE} WHERE bank_id='policy-review'")
            assert row['backend'] == 'shared' and row['policy'] == 'pinned_shared'
            assert row['promotion_prefix'] is None
            assert await conn.fetchval("SELECT count(*) FROM documents WHERE bank_id='policy-review'") == 1
            assert await conn.fetchval("SELECT count(*) FROM pg_trigger WHERE tgname='omh_promotion_capture'") == 0


async def test_list_revalidates_route_and_membership_after_discovery(pg_db_url, monkeypatch):
    from hindsight_api.engine.memories.postgres import PostgresMemories
    await setup(pg_db_url, monkeypatch)
    async with managed_engine(pg_db_url, mode='none') as mem:
        await mem.retain_batch_async('list-review', [{'content': 'Alice builds rockets.'}], document_id='doc', request_context=RequestContext(internal=True))
        store = get_memories()
        backend = await mem._get_backend()
        discovered, resume = asyncio.Event(), asyncio.Event()
        original = PostgresMemories.list_bank_rows
        calls = 0
        async def paused(self, *args, **kwargs):
            nonlocal calls
            rows = await original(self, *args, **kwargs)
            calls += 1
            if calls == 1:
                discovered.set()
                await resume.wait()
            return rows
        monkeypatch.setattr(PostgresMemories, 'list_bank_rows', paused)
        async with backend.acquire() as caller:
            task = asyncio.create_task(store.list_bank_rows(conn=caller, fq_table=None, where_clause="WHERE b.kind='memory'", params=[]))
            await asyncio.wait_for(discovered.wait(), 5)
            await Promotion(store).run('list-review')
            async with pg_conn(pg_db_url) as conn:
                await conn.execute("INSERT INTO banks(bank_id) VALUES('list-new-member')")
                assert await conn.fetchval("SELECT count(*) FROM documents WHERE bank_id='list-review'") == 0
            resume.set()
            rows = await asyncio.wait_for(task, 5)
            assert {r['bank_id'] for r in rows} == {'list-review', 'list-new-member'}
            assert next(r for r in rows if r['bank_id'] == 'list-review')['last_document_at'] is not None
            assert calls >= 4
