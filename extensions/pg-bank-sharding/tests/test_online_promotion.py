"""Real PostgreSQL concurrency, committed-source CDC, publication and recovery."""
import asyncio
import json

import asyncpg
import pytest
from hindsight_api.engine.memories import get_memories
from hindsight_api.models import RequestContext

from pg_bank_sharding.coordination import FENCE, session_lock
from pg_bank_sharding.ddl import SHARD_TABLE_ORDER, _advisory_key
from pg_bank_sharding.memories import ShardedPostgresMemories
from pg_bank_sharding.promotion import Promotion, catalog
from pg_bank_sharding.router import ROUTES_TABLE, ShardingConfig
from conftest import managed_engine, migrate_core_and_ext, pg_conn


async def seeded(db_url):
    await migrate_core_and_ext(db_url,dim=384)


async def assert_equal(conn, job):
    for t in job.tables.values():
        cols = ','.join('"'+c+'"' for c in t.columns)
        assert not await conn.fetchval(f'''SELECT EXISTS((SELECT {cols} FROM {t.relation()} s WHERE {t.predicate()}
            EXCEPT SELECT {cols} FROM {t.relation(True)}) UNION ALL
            (SELECT {cols} FROM {t.relation(True)} EXCEPT SELECT {cols} FROM {t.relation()} s WHERE {t.predicate()}))''',job.bank),t.name


async def prepare_job(store, conn, bank='promote'):
    job = Promotion(store)
    await job.validate()
    job.bank,job.schema,job.prefix,job.attempt = bank,'public','bank_test26','attempt-test'
    job.tables = await catalog(conn,'public',job.prefix)
    await conn.execute(f'''UPDATE {ROUTES_TABLE} SET migration_state='preparing',promotion_prefix=$2,attempt_id=$3
        WHERE bank_id=$1''',bank,job.prefix,job.attempt)
    await job.preflight(conn)
    await job.prepare(conn)
    return job


async def test_manual_promotion_native_flows_exact_eight_tables(pg_db_url,monkeypatch):
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS','0')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        rc = RequestContext(internal=True)
        ids = (await mem.retain_batch_async('promote',[{'content':'Alice builds rockets in Munich. Bob tests valves in Bremen.'}],document_id='doc',request_context=rc))[0]
        store = get_memories()
        async with pg_conn(pg_db_url) as conn:
            job = await prepare_job(store,conn)
            await job.copy_and_verify(conn)
            await assert_equal(conn,job)
            await store.invalidate_memory(conn=None,fq_table=None,bank_id='promote',unit_id=ids[0],reason='test')
            async with conn.transaction(isolation='repeatable_read'):
                await job.consume(conn)
            await assert_equal(conn,job)
            await store.restore_memory(conn=None,fq_table=None,bank_id='promote',unit_id=ids[0])
            await mem.retain_batch_async('promote',[{'content':'Carol now builds electric engines in Berlin.'}],document_id='second',request_context=rc)
            await mem.delete_document(bank_id='promote',document_id='second',request_context=rc)
            async with conn.transaction(isolation='repeatable_read'):
                while await job.consume(conn):
                    pass
            await assert_equal(conn,job)
            await job.cutover(conn)
            assert (await conn.fetchval(f"SELECT backend FROM {ROUTES_TABLE} WHERE bank_id='promote'"))=='sharded'
            await assert_equal(conn,job)
            await job.cleanup(conn)
            assert (await conn.fetchval(f"SELECT migration_state FROM {ROUTES_TABLE} WHERE bank_id='promote'"))=='idle'
            assert await conn.fetchval('SELECT count(*) FROM _omh_pg_bank_sharding.promotion_deltas')==0
            assert await conn.fetchval("SELECT count(*) FROM pg_trigger WHERE tgname='omh_promotion_capture'")==0
            for t in job.tables.values():
                assert await conn.fetchval(f'SELECT count(*) FROM {t.relation()} s WHERE {t.predicate()}',job.bank)==0
        assert (await mem.recall_async('promote','Alice rockets',request_context=rc)).results
        await mem.retain_batch_async('promote',[{'content':'David builds a new rover.'}],document_id='third',request_context=rc)
        await mem.delete_bank('promote',delete_bank_profile=True,request_context=rc)


async def test_late_lower_delta_and_rollback_ack_atomicity(pg_db_url,monkeypatch):
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS','0')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        rc = RequestContext(internal=True)
        await mem.retain_batch_async('promote',[{'content':'Alice and Bob build rockets.'}],document_id='first',request_context=rc)
        store = get_memories()
        async with pg_conn(pg_db_url) as conn, pg_conn(pg_db_url) as a, pg_conn(pg_db_url) as b:
            job = await prepare_job(store,conn)
            await job.copy_and_verify(conn)
            tx = a.transaction()
            await tx.start()
            await a.execute("UPDATE documents SET original_text='late A' WHERE id='first' AND bank_id='promote'")
            await b.execute("INSERT INTO documents(id,bank_id,original_text) VALUES('other','promote','early B')")
            async with conn.transaction(isolation='repeatable_read'):
                assert await job.consume(conn)>0
            await tx.commit()
            async with conn.transaction(isolation='repeatable_read'):
                assert await job.consume(conn)>0  # lower ID remains visible/pending
            await assert_equal(conn,job)
            await b.execute("UPDATE documents SET original_text='ack crash' WHERE id='first' AND bank_id='promote'")
            with pytest.raises(RuntimeError):
                async with conn.transaction(isolation='repeatable_read'):
                    await job.consume(conn)
                    raise RuntimeError('crash before ack commit')
            assert await conn.fetchval("SELECT count(*) FROM _omh_pg_bank_sharding.promotion_deltas")>0
            async with conn.transaction(isolation='repeatable_read'):
                await job.consume(conn)
            tx = a.transaction()
            await tx.start()
            await a.execute("UPDATE documents SET original_text='rolled back sequence gap' WHERE id='first' AND bank_id='promote'")
            await tx.rollback()
            await assert_equal(conn,job)
            await job.cutover(conn)
            await job.cleanup(conn)


async def test_operation_transaction_and_stream_fences(pg_db_url,monkeypatch):
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        rc = RequestContext(internal=True)
        await mem.retain_batch_async('promote',[{'content':'Alice builds rockets.'}],document_id='doc',request_context=rc)
        store = get_memories()
        backend = await mem._get_backend()
        async with pg_conn(pg_db_url) as fence:
            async with backend.acquire() as conn:
                async with conn.transaction():
                    await store.count_memories(conn=conn,fq_table=None,bank_id='promote')
                    with pytest.raises(TimeoutError):
                        async with session_lock(fence,FENCE,_advisory_key('public','promote'),budget=.08):
                            pass
                    async with session_lock(fence,FENCE,_advisory_key('public','other'),budget=.08):
                        pass
                async with session_lock(fence,FENCE,_advisory_key('public','promote'),budget=.08):
                    pass
            async with store.operation():
                async with store._scoped_bank_route('promote'):
                    pass
                with pytest.raises(TimeoutError):
                    async with session_lock(fence,FENCE,_advisory_key('public','promote'),budget=.08):
                        pass
            stream = store.iter_transfer_documents(backend=backend,fq_table=None,bank_id='promote',
                document_ids=None,include_lifecycle=True,batch_size=1)
            await anext(stream)
            with pytest.raises(TimeoutError):
                async with session_lock(fence,FENCE,_advisory_key('public','promote'),budget=.08):
                    pass
            await stream.aclose()
            async with session_lock(fence,FENCE,_advisory_key('public','promote'),budget=.08):
                pass
            # A stale pre-protection repeatable-read snapshot is rejected explicitly.
            async with backend.acquire() as conn:
                async with conn._conn.transaction(isolation='repeatable_read'):
                    await conn.fetchval('SELECT 1')
                    with pytest.raises(RuntimeError,match='READ COMMITTED'):
                        await store.count_memories(conn=conn,fq_table=None,bank_id='promote')


async def test_recovery_before_and_after_publication_and_no_artifact_rejection(pg_db_url,monkeypatch):
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS','0')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        rc = RequestContext(internal=True)
        await mem.retain_batch_async('promote',[{'content':'Alice builds rockets.'}],document_id='doc',request_context=rc)
        store = get_memories()
        dry = await Promotion(store).run('promote',dry_run=True)
        assert set(dry['rows'])==set(SHARD_TABLE_ORDER)
        async with pg_conn(pg_db_url) as conn:
            assert not await conn.fetchval(f"SELECT promotion_prefix FROM {ROUTES_TABLE} WHERE bank_id='promote'")
            job = await prepare_job(store,conn)
        assert (await Promotion(store).run('promote'))['migration_state']=='failed'
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval('SELECT to_regclass($1)',f'public.{job.prefix}_memory_units') is None
            await conn.execute(f"UPDATE {ROUTES_TABLE} SET migration_state='idle',retry_after=NULL WHERE bank_id='promote'")
            job = await prepare_job(store,conn)
            await job.copy_and_verify(conn)
            await job.cutover(conn)
        assert (await Promotion(store).run('promote'))['backend']=='sharded'
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval(f"SELECT migration_state FROM {ROUTES_TABLE} WHERE bank_id='promote'")=='idle'
        original = store._sharding_config
        store._sharding_config = ShardingConfig(mode='auto',route_cache_ttl_seconds=1)
        with pytest.raises(ValueError,match='TTL 0'):
            await Promotion(store).run('missing',dry_run=True)
        store._sharding_config = original


async def test_generated_pk_changes_and_real_entity_cascade(pg_db_url,monkeypatch):
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS','0')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        await mem.retain_batch_async('promote',[{'content':'Alice and Bob build rockets in Munich.'}],document_id='doc',request_context=RequestContext(internal=True))
        async with pg_conn(pg_db_url) as conn:
            await conn.execute("ALTER TABLE documents ADD COLUMN generated_length integer GENERATED ALWAYS AS (length(original_text)) STORED")
            await conn.execute("INSERT INTO documents(id,bank_id,original_text) VALUES('rename-old','promote','one')")
            job = await prepare_job(get_memories(),conn)
            await job.copy_and_verify(conn)
            await conn.execute("UPDATE documents SET id='rename-new',original_text='new generated value' WHERE id='rename-old' AND bank_id='promote'")
            entity = await conn.fetchval("SELECT id FROM entities WHERE bank_id='promote' LIMIT 1")
            assert entity is not None
            children = await conn.fetchval('SELECT count(*) FROM unit_entities WHERE entity_id=$1',entity)
            assert children>0
            await conn.execute('DELETE FROM entities WHERE id=$1',entity)
            assert await conn.fetchval("SELECT count(*) FROM _omh_pg_bank_sharding.promotion_deltas WHERE bank_id='promote' AND table_name='unit_entities'")>=children
            async with conn.transaction(isolation='repeatable_read'):
                while await job.consume(conn):
                    pass
            await assert_equal(conn,job)
            assert await conn.fetchval(f'SELECT generated_length FROM public.{job.prefix}_documents WHERE id=$1','rename-new')==len('new generated value')
            await job.cutover(conn)
            await job.cleanup(conn)


async def test_native_writers_overlap_backfill_snapshot_and_control_tables_survive(pg_db_url,monkeypatch):
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS','0')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        rc = RequestContext(internal=True)
        ids = (await mem.retain_batch_async('promote',[{'content':'Alice builds rockets in Munich.'}],document_id='doc',request_context=rc))[0]
        await mem.retain_batch_async('unrelated',[{'content':'Bob grows apples.'}],document_id='other',request_context=rc)
        async with pg_conn(pg_db_url) as conn:
            job = await prepare_job(get_memories(),conn)
            snapshot, release = asyncio.Event(),asyncio.Event()
            copy_block = job._copy_block
            first = True
            async def barrier(c,t,block,end_block):
                nonlocal first
                if first:
                    first = False
                    snapshot.set()
                    await release.wait()
                await copy_block(c,t,block,end_block)
            job._copy_block = barrier
            copying = asyncio.create_task(job.copy_and_verify(conn))
            await snapshot.wait()
            try:
                await mem.retain_batch_async('promote',[{'content':'Carol builds electric engines in Berlin.'}],document_id='new',request_context=rc)
                await get_memories().invalidate_memory(conn=None,fq_table=None,bank_id='promote',unit_id=ids[0],reason='overlap')
                assert (await mem.recall_async('unrelated','Bob apples',request_context=rc)).results
                await mem.delete_document(bank_id='promote',document_id='new',request_context=rc)
            finally:
                release.set()
            await copying
            async with conn.transaction(isolation='repeatable_read'):
                while await job.consume(conn):
                    pass
            await assert_equal(conn,job)
            controls = {}
            for table in ('observation_history','graph_maintenance_queue','entity_maintenance_queue'):
                controls[table] = await conn.fetchval(f'SELECT jsonb_agg(to_jsonb(s)) FROM public.{table} s')
            await job.cutover(conn)
            await job.cleanup(conn)
            for table,before in controls.items():
                assert await conn.fetchval(f'SELECT jsonb_agg(to_jsonb(s)) FROM public.{table} s')==before


async def test_popular_entity_over_50k_dependents_does_not_expand_parent_closure(pg_db_url,monkeypatch):
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        await mem.retain_batch_async('promote',[{'content':'Alice builds rockets.'}],document_id='doc',request_context=RequestContext(internal=True))
        async with pg_conn(pg_db_url) as conn:
            job = await prepare_job(get_memories(),conn)
            t = job.tables['memory_units']
            cols = ','.join('"'+c+'"' for c in t.columns)
            select = ','.join('gen_random_uuid()' if c=='id' else 'NULL' if c=='embedding' else 's."'+c+'"' for c in t.columns)
            await conn.execute(f'INSERT INTO memory_units({cols}) SELECT {select} FROM (SELECT * FROM memory_units WHERE bank_id=$1 LIMIT 1) s CROSS JOIN generate_series(1,50001)',job.bank)
            entity = await conn.fetchval("SELECT id FROM entities WHERE bank_id='promote' LIMIT 1")
            await conn.execute('INSERT INTO unit_entities(unit_id,entity_id) SELECT id,$1 FROM memory_units WHERE bank_id=$2 ON CONFLICT DO NOTHING',entity,job.bank)
            for table in job.tables.values():
                columns = ','.join('"'+c+'"' for c in table.columns)
                await conn.execute(f'INSERT INTO {table.relation(True)}({columns}) SELECT {columns} FROM {table.relation()} s WHERE {table.predicate()} ON CONFLICT DO NOTHING',job.bank)
            await conn.execute('DELETE FROM _omh_pg_bank_sharding.promotion_deltas')
            await conn.execute('DELETE FROM entities WHERE id=$1',entity)
            assert await conn.fetchval("SELECT count(*) FROM _omh_pg_bank_sharding.promotion_deltas WHERE table_name='unit_entities'")>50000
            # A single absent entity dirty key uses PG target cascades, not a 50k key enumeration.
            async with conn.transaction(isolation='repeatable_read'):
                await job.reconcile(conn,{'entities':[{'id':str(entity)}]})
            assert await conn.fetchval(f'SELECT count(*) FROM {job.tables["unit_entities"].relation(True)} WHERE entity_id=$1',entity)==0
            await assert_equal(conn,job)
            await job.abort(conn,'large closure test complete')


async def test_trigger_ddl_yields_to_unrelated_writer_and_coverage_barrier(pg_db_url,monkeypatch):
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS','0')
    monkeypatch.setattr('pg_bank_sharding.promotion.DDL_RETRIES',2)
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        rc = RequestContext(internal=True)
        await mem.retain_batch_async('promote',[{'content':'Alice builds rockets.'}],document_id='doc',request_context=rc)
        await mem.retain_batch_async('unrelated',[{'content':'Bob grows apples.'}],document_id='other',request_context=rc)
        async with pg_conn(pg_db_url) as conn,pg_conn(pg_db_url) as writer,pg_conn(pg_db_url) as other:
            job = Promotion(get_memories())
            job.bank,job.schema,job.prefix,job.attempt = 'promote','public','bank_overlap','overlap'
            job.tables = await catalog(conn,job.schema,job.prefix)
            await conn.execute(f"UPDATE {ROUTES_TABLE} SET migration_state='preparing',promotion_prefix=$1,attempt_id=$2 WHERE bank_id='promote'",job.prefix,job.attempt)
            tx = writer.transaction()
            await tx.start()
            await writer.execute("UPDATE documents SET original_text='writer crossing trigger installation' WHERE bank_id='promote'")
            installing = asyncio.create_task(job.prepare(conn))
            await asyncio.sleep(.02)
            async with asyncio.timeout(.5):
                await other.execute("UPDATE documents SET original_text='unrelated still writes' WHERE bank_id='unrelated'")
            with pytest.raises(asyncpg.LockNotAvailableError):
                await installing
            await tx.commit()
            await job.prepare(conn)
            await job.copy_and_verify(conn)
            await assert_equal(conn,job)
            await job.cutover(conn)
            await job.cleanup(conn)


async def test_faults_index_final_tail_and_post_publication_cleanup(pg_db_url,monkeypatch):
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS','0')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        await mem.retain_batch_async('promote',[{'content':'Alice builds rockets.'}],document_id='doc',request_context=RequestContext(internal=True))
        store = get_memories()
        import pg_bank_sharding.promotion as module
        index = module.ensure_shard_vector_index
        async def fail_index(*args,**kwargs):
            raise RuntimeError('index fault')
        monkeypatch.setattr(module,'ensure_shard_vector_index',fail_index)
        with pytest.raises(RuntimeError,match='index fault'):
            await Promotion(store).run('promote')
        monkeypatch.setattr(module,'ensure_shard_vector_index',index)
        async with pg_conn(pg_db_url) as conn:
            row = await conn.fetchrow(f"SELECT * FROM {ROUTES_TABLE} WHERE bank_id='promote'")
            assert row['backend']=='shared' and row['migration_state']=='failed' and row['promotion_prefix'] is None
            job = await prepare_job(store,conn)
            await job.copy_and_verify(conn)
            consume = job.consume
            async def oversized(c,*,final=False):
                if final:
                    raise TimeoutError('tail fault')
                return await consume(c)
            job.consume = oversized
            with pytest.raises(TimeoutError):
                await job.cutover(conn)
            assert await conn.fetchval(f"SELECT backend FROM {ROUTES_TABLE} WHERE bank_id='promote'")=='shared'
            await job.abort(conn,'tail retry teardown')
        cleanup = Promotion.cleanup
        async def fail_cleanup(self,c):
            raise RuntimeError('cleanup fault after publication')
        monkeypatch.setattr(Promotion,'cleanup',fail_cleanup)
        with pytest.raises(RuntimeError,match='cleanup fault'):
            await Promotion(store).run('promote')
        monkeypatch.setattr(Promotion,'cleanup',cleanup)
        assert (await Promotion(store).run('promote'))['backend']=='sharded'
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval(f"SELECT migration_state FROM {ROUTES_TABLE} WHERE bank_id='promote'")=='idle'


async def test_cluster_slots_capacity_threshold_samples_and_policy(pg_db_url,monkeypatch):
    from dataclasses import replace
    from pg_bank_sharding.coordination import SLOTS
    from pg_bank_sharding.promotion import PromotionWorker
    from pg_bank_sharding.cli import _set_policy
    from hindsight_api.config import HindsightConfig
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS','0')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        rc = RequestContext(internal=True)
        await mem.retain_batch_async('promote',[{'content':'Alice builds rockets.'}],document_id='doc',request_context=rc)
        store = get_memories()
        second = ShardedPostgresMemories(context=mem._ext_ctx)
        try:
            config = replace(store._sharding_config,mode='auto',promote_min_rows=1,max_sharded_banks=1)
            store._sharding_config = second._sharding_config = config
            async with pg_conn(pg_db_url) as conn:
                async with session_lock(conn,SLOTS,0):
                    with pytest.raises(TimeoutError,match='slots'):
                        await Promotion(second).run('promote')
                    assert await conn.fetchval(f"SELECT promotion_prefix FROM {ROUTES_TABLE} WHERE bank_id='promote'") is None
            await PromotionWorker(store).tick()
            await PromotionWorker(second).tick()
            async with pg_conn(pg_db_url) as conn:
                assert await conn.fetchval(f"SELECT threshold_samples FROM {ROUTES_TABLE} WHERE bank_id='promote'")==1
                await conn.execute(f"UPDATE {ROUTES_TABLE} SET sampled_at=clock_timestamp()-interval '601 seconds' WHERE bank_id='promote'")
            await PromotionWorker(second).tick()
            async with pg_conn(pg_db_url) as conn:
                assert await conn.fetchval(f"SELECT backend FROM {ROUTES_TABLE} WHERE bank_id='promote'")=='sharded'
            await mem.retain_batch_async('next',[{'content':'Bob builds engines.'}],document_id='next',request_context=rc)
            with pytest.raises(ValueError,match='capacity'):
                await Promotion(store).run('next',automatic=True)
            assert (await Promotion(store).run('next'))['backend']=='sharded'  # manual warns past auto cap
            with pytest.raises(ValueError,match='demotion'):
                await _set_policy(HindsightConfig.from_env(),'next','public','pinned_shared')
            await mem.retain_batch_async('pinned',[{'content':'Carol makes valves.'}],document_id='pinned',request_context=rc)
            await _set_policy(HindsightConfig.from_env(),'pinned','public','pinned_shared')
            with pytest.raises(ValueError,match='pinned_shared'):
                await Promotion(store).run('pinned')
            async with pg_conn(pg_db_url) as conn:
                await conn.execute(f"UPDATE {ROUTES_TABLE} SET policy='pinned_sharded' WHERE bank_id='pinned'")
            store._sharding_config = replace(config,mode='none',promote_min_rows=0,max_sharded_banks=10)
            await PromotionWorker(store).tick()
            async with pg_conn(pg_db_url) as conn:
                assert await conn.fetchval(f"SELECT backend FROM {ROUTES_TABLE} WHERE bank_id='pinned'")=='sharded'
        finally:
            await second.shutdown()


async def test_direct_buffers_nested_children_and_cancellation_hold_live_lease(pg_db_url,monkeypatch):
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        await mem.retain_batch_async('promote',[{'content':'Alice builds rockets.'}],document_id='doc',request_context=RequestContext(internal=True))
        store = get_memories()
        backend = await mem._get_backend()
        resolver = store.create_entity_resolver(backend=backend)
        async with pg_conn(pg_db_url) as fence:
            await resolver.resolve_entities_batch('promote',[{'text':'DirectBuffered'}],'context',None)
            assert resolver._pending_stats
            with pytest.raises(TimeoutError):
                async with session_lock(fence,FENCE,_advisory_key('public','promote'),budget=.08):
                    pass
            await resolver.flush_pending_stats()
            async with session_lock(fence,FENCE,_advisory_key('public','promote'),budget=.08):
                pass
            await resolver.resolve_entities_batch('promote',[{'text':'DiscardedBuffered'}],'context',None)
            resolver.discard_pending_stats()
            if resolver._release_tasks:
                await asyncio.gather(*resolver._release_tasks)
            async with session_lock(fence,FENCE,_advisory_key('public','promote'),budget=.08):
                pass
            entered,release = asyncio.Event(),asyncio.Event()
            async def sibling():
                async with store._scoped_bank_route('promote'):
                    entered.set()
                    await release.wait()
            async def operation():
                async with store.operation():
                    task = asyncio.create_task(sibling())
                    await entered.wait()
                    assert not task.done()
                    raise RuntimeError('one gather branch failed')
            task = asyncio.create_task(operation())
            await entered.wait()
            await asyncio.sleep(.02)
            assert not task.done()
            with pytest.raises(TimeoutError):
                async with session_lock(fence,FENCE,_advisory_key('public','promote'),budget=.08):
                    pass
            release.set()
            with pytest.raises(RuntimeError):
                await task
            async with session_lock(fence,FENCE,_advisory_key('public','promote'),budget=.08):
                pass
            started = asyncio.Event()
            async def cancel_operation():
                async with store.operation():
                    async with store._scoped_bank_route('promote'):
                        started.set()
                        await asyncio.Event().wait()
            pending = asyncio.create_task(cancel_operation())
            await started.wait()
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            async with session_lock(fence,FENCE,_advisory_key('public','promote'),budget=.08):
                pass


async def test_cutover_budget_yields_durable_certificate_and_resumes(pg_db_url,monkeypatch):
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS','0')
    monkeypatch.setattr('pg_bank_sharding.promotion.CUTOVER_BUDGET',.05)
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        await mem.retain_batch_async('promote',[{'content':'Alice builds rockets.'}],document_id='doc',request_context=RequestContext(internal=True))
        store = get_memories()
        ready,advance = asyncio.Event(),asyncio.Event()
        original = Promotion.copy_and_verify
        async def pause(self,conn):
            await original(self,conn)
            ready.set()
            await advance.wait()
        monkeypatch.setattr(Promotion,'copy_and_verify',pause)
        running = asyncio.create_task(Promotion(store).run('promote'))
        await ready.wait()
        stream = store.iter_transfer_documents(backend=await mem._get_backend(),fq_table=None,bank_id='promote',document_ids=None,include_lifecycle=True,batch_size=1)
        await anext(stream)
        advance.set()
        result = await running
        assert result['deferred'] and result['backend']=='shared'
        async with pg_conn(pg_db_url) as conn:
            prefix = await conn.fetchval(f"SELECT promotion_prefix FROM {ROUTES_TABLE} WHERE bank_id='promote'")
            assert prefix
            assert await conn.fetchval(f"SELECT capture_ready FROM {ROUTES_TABLE} WHERE bank_id='promote'")
        await stream.aclose()
        result = await Promotion(store).run('promote')
        assert result['backend']=='sharded' and result['table_prefix']==prefix


@pytest.mark.parametrize('published',[False,True])
async def test_process_death_releases_cluster_slot_and_recovers(pg_db_url,monkeypatch,published):
    import os
    import sys
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS','0')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url,mode='none') as mem:
        await mem.retain_batch_async('promote',[{'content':'Alice builds rockets.'}],document_id='doc',request_context=RequestContext(internal=True))
        script = '''
import asyncio,sys,asyncpg
from pg_bank_sharding.memories import ShardedPostgresMemories
from pg_bank_sharding.promotion import Promotion,catalog
from pg_bank_sharding.router import ROUTES_TABLE
from pg_bank_sharding.coordination import OWNER,SLOTS,session_lock
from pg_bank_sharding.ddl import _advisory_key
async def main():
 store=ShardedPostgresMemories()
 store._core_dsn=sys.argv[1]
 conn=await asyncpg.connect(sys.argv[1])
 async with session_lock(conn,OWNER,_advisory_key('public','promote')),session_lock(conn,SLOTS,0):
  job=Promotion(store)
  job.bank,job.schema,job.prefix,job.attempt='promote','public','bank_process26','process26'
  job.tables=await catalog(conn,'public',job.prefix)
  await conn.execute(f"UPDATE {ROUTES_TABLE} SET migration_state='preparing',promotion_prefix=$1,attempt_id=$2 WHERE bank_id='promote'",job.prefix,job.attempt)
  await job.prepare(conn)
  if sys.argv[2]=='published':
   await job.copy_and_verify(conn)
   await job.cutover(conn)
  print('READY',flush=True)
  await asyncio.Event().wait()
asyncio.run(main())
'''
        child = await asyncio.create_subprocess_exec(sys.executable,'-c',script,pg_db_url,'published' if published else 'preparing',stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE,env=dict(os.environ))
        try:
            async with asyncio.timeout(15):
                ready = await child.stdout.readline()
            assert ready==b'READY\n'
        finally:
            if child.returncode is None:
                child.kill()
            await child.wait()
        result = await Promotion(get_memories()).run('promote')
        assert result['backend']==('sharded' if published else 'shared')
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval('SELECT count(*) FROM _omh_pg_bank_sharding.promotion_deltas')==0
            assert await conn.fetchval("SELECT count(*) FROM pg_trigger WHERE tgname='omh_promotion_capture'")==0
            if not published:
                assert await conn.fetchval("SELECT to_regclass('public.bank_process26_memory_units')") is None
                assert await conn.fetchval("SELECT count(*) FROM public.memory_units WHERE bank_id='promote'")>0
        if published:
            assert (await mem.recall_async('promote','Alice rockets',request_context=RequestContext(internal=True))).results


async def test_worker_before_migrations_and_store_shutdown(pg_db_url,monkeypatch):
    from pg_bank_sharding.promotion import PromotionWorker
    monkeypatch.setenv('HINDSIGHT_API_DATABASE_URL',pg_db_url)
    monkeypatch.setenv('EXT_PG_BANK_SHARDING_MODE','auto')
    store = ShardedPostgresMemories()
    store._core_dsn = pg_db_url
    try:
        await PromotionWorker(store).tick()
        assert store._core_backend is None and store._coord_pool is None
        await store._ensure_core_backend()  # explicit standalone callers still own backend creation
        assert store._owns_core_backend
        await PromotionWorker(store).tick()
        assert store._coord_pool is None  # even a ready backend must wait for metadata
        await store.initialize()
        assert store._promotion_task is not None
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval("SELECT to_regclass('_omh_pg_bank_sharding.bank_storage_routes')") is None
    finally:
        await store.shutdown()
    assert store._promotion_task is None and store._coord_pool is None


def test_cli_promotion_dry_run_status_and_policy(pg_db_url,monkeypatch):
    from typer.testing import CliRunner
    from pg_bank_sharding.cli import app
    monkeypatch.setenv('HINDSIGHT_API_DATABASE_URL',pg_db_url)
    monkeypatch.setenv('EXT_PG_BANK_SHARDING_MODE','none')
    monkeypatch.setenv('EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS','0')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS','0')
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION','false')
    async def setup():
        await seeded(pg_db_url)
        async with managed_engine(pg_db_url,mode='none') as mem:
            await mem.retain_batch_async('cli-bank',[{'content':'Alice builds rockets.'}],document_id='doc',request_context=RequestContext(internal=True))
    asyncio.run(setup())
    runner = CliRunner()
    dry = runner.invoke(app,['promote-bank','cli-bank','--dry-run'])
    assert dry.exit_code==0,dry.exception
    assert set(json.loads(dry.stdout)['rows'])==set(SHARD_TABLE_ORDER)
    policy = runner.invoke(app,['set-bank-policy','cli-bank','pinned_shared'])
    assert policy.exit_code==0,policy.exception
    blocked = runner.invoke(app,['promote-bank','cli-bank'])
    assert blocked.exit_code!=0 and 'pinned_shared' in str(blocked.exception)
    assert runner.invoke(app,['set-bank-policy','cli-bank','auto']).exit_code==0
    result = runner.invoke(app,['promote-bank','cli-bank'])
    assert result.exit_code==0,result.exception
    assert json.loads(result.stdout)['backend']=='sharded'
    status = runner.invoke(app,['sharding-status','--schema','public'])
    assert status.exit_code==0,status.exception
    assert json.loads(status.stdout)['routes'][0]['migration_state']=='idle'
