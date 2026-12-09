"""Durable one-way online promotion with committed-source dirty-key reconciliation.

The ledger is a pending set, never a commit-order sequence. Each mutation and
acknowledgement uses one fresh source snapshot. A verification sweep certifies
all key ranges before the final bounded tail is published under the fence.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import secrets
import time
from collections import OrderedDict, defaultdict
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from typing import Any

import asyncpg
from hindsight_api.config import DEFAULT_DATABASE_SCHEMA, get_config
from hindsight_api.pg0 import resolve_database_url

from pg_bank_sharding.coordination import ADMISSION, FENCE, OWNER, SCANNER, SLOTS, database_identity, session_lock
from pg_bank_sharding.ddl import (SHARD_TABLE_ORDER, _advisory_key, _fetch_table_constraints,
    drop_bank_tables, ensure_shard_vector_index, provision_bank_tables, safe_prefixed_ident,
    shard_tables_and_vector_index_ready, sync_table_constraints_and_indexes)
from pg_bank_sharding.router import BUCKETS_TABLE, BankRoute, ROUTES_TABLE, fq_ident, quote_ident

logger = logging.getLogger(__name__)
LEDGER = '_omh_pg_bank_sharding.promotion_deltas'
BATCH_SIZE = 5000
COPY_BLOCK_RANGE = 4096
CLEANUP_BATCH_INITIAL = 1000
CLEANUP_BATCH_MIN = 1
CLEANUP_BATCH_STEP = 250
CLEANUP_FAST_THRESHOLD = 1.0
CLEANUP_MIN_BATCH_RETRIES = 3
CUTOVER_BUDGET = 5.0
FAILURE_BACKOFF = 900
DDL_FAILURE_BACKOFF = 60
WORKER_TICK_INTERVAL = 60
AUTO_SAMPLE_INTERVAL = 600
COLD_SCHEMA_MIN_BYTES_PER_ROW = 128
BELOW_THRESHOLD_CACHE_MAX = 4096
STABILITY_GRACE = 1.0
DDL_RETRIES = 40
DDL_BUDGET = 5.0
LOW_MAINTENANCE_WORK_MEM_BYTES = 64 * 1024 * 1024


def decode(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


@dataclass
class Table:
    name: str
    schema: str
    prefix: str
    pk: list[str]
    columns: list[str]
    fks: list[Any]
    direct: bool
    index_keys: list[str]
    identities: list[str]
    nullable_keys: list[str]
    source_prefix: str | None = None

    def key_expressions(self, alias: str) -> list[str]:
        expressions = []
        for expression in self.index_keys:
            for col in sorted(self.pk, key=len, reverse=True):
                expression = re.sub(r'(?<![\w.])"?'+re.escape(col)+r'"?(?![\w])',alias+"."+quote_ident(col),expression)
            expressions.append(expression)
        return expressions

    def ordering(self, alias: str) -> str:
        return ",".join(self.key_expressions(alias))

    def relation(self, target: bool = False) -> str:
        if target:
            return fq_ident(self.schema, f'{self.prefix}_{self.name}')
        src_name = f'{self.source_prefix}_{self.name}' if self.source_prefix else self.name
        return fq_ident(self.schema, src_name)

    def key(self, alias: str = 's') -> str:
        args = ','.join(f"'{c}',{alias}.{quote_ident(c)}" for c in self.pk)
        return f'jsonb_build_object({args})'

    def match(self, alias: str, param: str) -> str:
        return f'EXISTS (SELECT 1 FROM jsonb_populate_recordset(NULL::{self.relation()}, {param}::jsonb) dirty_key WHERE {self.same_key(alias, "dirty_key")})'

    def same_key(self, left: str, right: str) -> str:
        # Compare the indexed expressions first. Raw nullable inputs distinguish
        # NULL from a COALESCE sentinel without hiding the expression index.
        comparisons = []
        for expr, a, b in zip(self.index_keys, self.key_expressions(left), self.key_expressions(right), strict=True):
            comparison = f'({a})=({b})'
            if expr.strip('"') in self.nullable_keys:
                comparison = f'({comparison} OR ({a} IS NULL AND {b} IS NULL))'
            comparisons.append(comparison)
        # Array equality treats NULL elements as equal and remains hashable, so
        # PostgreSQL can put the bounded key set before the indexed relation.
        exact = [f'ARRAY[{left}.{quote_ident(c)}]=ARRAY[{right}.{quote_ident(c)}]' for c in self.nullable_keys]
        return ' AND '.join([*comparisons, *exact])

    def predicate(self, alias: str = 's', bank: str = '$1') -> str:
        if self.direct:
            return f'{alias}.bank_id = {bank}'
        if self.name == 'unit_entities':
            mu = f'{self.source_prefix}_memory_units' if self.source_prefix else 'memory_units'
            return f'EXISTS (SELECT 1 FROM {fq_ident(self.schema, mu)} owner_bank WHERE owner_bank.id={alias}.unit_id AND owner_bank.bank_id={bank})'
        ent = f'{self.source_prefix}_entities' if self.source_prefix else 'entities'
        return f'EXISTS (SELECT 1 FROM {fq_ident(self.schema, ent)} owner_bank WHERE owner_bank.id={alias}.entity_id_1 AND owner_bank.bank_id={bank})'


async def catalog(conn: Any, schema: str, prefix: str, *, source_prefix: str | None = None) -> dict[str, Table]:
    out = {}
    src_prefix = source_prefix or None
    for name in SHARD_TABLE_ORDER:
        phys_name = f'{src_prefix}_{name}' if src_prefix else name
        attrs = await conn.fetch('''SELECT a.attname, a.attnotnull, a.attgenerated::text AS generated, a.attidentity::text AS identity
            FROM pg_attribute a WHERE a.attrelid=$1::regclass AND a.attnum>0 AND NOT a.attisdropped
            ORDER BY a.attnum''', fq_ident(schema, phys_name))
        constraints = await _fetch_table_constraints(conn, schema, phys_name)
        pk = next((list(c['local_cols']) for c in constraints if c['contype']=='p'), None)
        index_keys = list(pk or [])
        if not pk:
            index = await conn.fetchrow("""SELECT i.indexrelid,
                ARRAY(SELECT pg_get_indexdef(i.indexrelid,k,true) FROM generate_series(1,i.indnkeyatts) k) AS expressions,
                ARRAY(SELECT DISTINCT a.attname FROM pg_depend d JOIN pg_attribute a
                  ON a.attrelid=d.refobjid AND a.attnum=d.refobjsubid
                  WHERE d.objid=i.indexrelid AND d.refobjid=i.indrelid AND d.refobjsubid>0 ORDER BY a.attname) AS columns
                FROM pg_index i WHERE i.indrelid=$1::regclass AND i.indisunique AND i.indisvalid
                  AND i.indpred IS NULL ORDER BY i.indnkeyatts LIMIT 1""",fq_ident(schema,phys_name))
            if index:
                pk,index_keys = list(index['columns']),list(index['expressions'])
        if not pk:
            raise RuntimeError(f'Promotion requires a unique catalog key on {schema}.{phys_name}')
        cols = [a['attname'] for a in attrs if not a['generated'] and a['attname'] != 'embedding_next']
        fks = []
        for c in constraints:
            if c['contype'] != 'f' or c['ref_schema'] != schema:
                continue
            ref_tbl = c['ref_table']
            if src_prefix and ref_tbl and ref_tbl.startswith(f'{src_prefix}_'):
                ref_tbl = ref_tbl.removeprefix(f'{src_prefix}_')
            if ref_tbl in SHARD_TABLE_ORDER:
                fk_dict = dict(c)
                fk_dict['ref_table'] = ref_tbl
                fks.append(fk_dict)
        out[name] = Table(name, schema, prefix, pk, cols, fks, 'bank_id' in cols,index_keys,[a['attname'] for a in attrs if a['identity']],
                          [a['attname'] for a in attrs if a['attname'] in pk and not a['attnotnull']], source_prefix=src_prefix)
    return out


class CutoverDeferred(TimeoutError):
    """A healthy captured/certified job yielded its bounded cutover budget."""


class Promotion:
    def __init__(self, store: Any):
        self.store = store
        self.config = store._sharding_config
        self.tables: dict[str, Table] = {}
        self.bank = ''
        self.schema = ''
        self.attempt = ''
        self.prefix = ''
        self.source_prefix: str | None = None
        self.progress: dict = {}

    def _source_prefix_key(self) -> str:
        return self.source_prefix or ''

    def _capture_function(self, table_name: str) -> str:
        suffix = f'{self.schema}_{self.source_prefix}_{table_name}' if self.source_prefix else f'{self.schema}_{table_name}'
        return fq_ident('_omh_pg_bank_sharding', safe_prefixed_ident('capture', suffix))

    async def validate(self) -> str:
        await self.store._ensure_core_backend()
        core = self.store._core_dsn or self.store._resolve_core_db_url()
        if not core:
            raise ValueError('Online promotion requires a resolved PostgreSQL data URL')
        core = await resolve_database_url(core)
        for route in (self.config.database_url, os.getenv('EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL'),
                      os.getenv('HINDSIGHT_API_MIGRATION_DATABASE_URL')):
            if route and database_identity(await resolve_database_url(route)) != database_identity(core):
                raise ValueError('Online promotion requires data, routing and migration connections in the same database')
        return core

    async def state(self, conn: Any) -> Any:
        return await conn.fetchrow(f'SELECT * FROM {ROUTES_TABLE} WHERE tenant_schema=$1 AND bank_id=$2', self.schema, self.bank)

    async def save(self, conn: Any, state: str | None = None) -> None:
        status = await conn.execute(f'''UPDATE {ROUTES_TABLE} SET progress=$4::jsonb,
            migration_state=COALESCE($5,migration_state), updated_at=clock_timestamp()
            WHERE tenant_schema=$1 AND bank_id=$2 AND attempt_id=$3 AND (backend='sharded' OR policy<>'pinned_shared')''',
            self.schema, self.bank, self.attempt, json.dumps(self.progress), state)
        if status != 'UPDATE 1':
            raise RuntimeError('Promotion attempt lost ownership')

    async def report(self, conn: Any, bank: str, schema: str) -> dict:
        row = await conn.fetchrow(
            f'SELECT backend, table_prefix FROM {ROUTES_TABLE} WHERE tenant_schema=$1 AND bank_id=$2',
            schema,
            bank,
        ) if await conn.fetchval('SELECT to_regclass($1) IS NOT NULL', ROUTES_TABLE) else None
        src_prefix = row['table_prefix'] if row and row['backend'] == 'pooled' and row['table_prefix'] else None
        tables = await catalog(conn, schema, '', source_prefix=src_prefix)
        counts, sizes, estimates = {}, {}, {}
        for name, t in tables.items():
            counts[name] = await conn.fetchval(f'SELECT count(*) FROM {t.relation()} s WHERE {t.predicate()}', bank)
            sizes[name] = await conn.fetchval('SELECT pg_total_relation_size($1::regclass)', t.relation())
            total = await conn.fetchval('SELECT reltuples FROM pg_class WHERE oid=$1::regclass',t.relation())
            estimates[name] = int(sizes[name]*counts[name]/max(float(total),counts[name],1))
        return {
            'bank_id': bank,
            'schema': schema,
            'source_prefix': src_prefix or '',
            'rows': counts,
            'shared_relation_bytes': sizes,
            'estimated_bank_bytes': estimates,
        }

    async def schema_signature(self, conn: Any, *, target: bool = False) -> list:
        active_prefix = self.prefix if target else self.source_prefix
        rel_names = [f'{active_prefix}_{n}' if active_prefix else n for n in SHARD_TABLE_ORDER]
        rows = await conn.fetch("""SELECT c.relname,a.attname,a.atttypid,a.atttypmod,
            a.attnotnull,a.attgenerated::text,a.attidentity::text,
            CASE WHEN a.attidentity='' THEN pg_get_expr(d.adbin,d.adrelid) END AS expression
            FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
            LEFT JOIN pg_attrdef d ON d.adrelid=c.oid AND d.adnum=a.attnum
            WHERE n.nspname=$1 AND c.relname=ANY($2::text[]) AND a.attname<>'embedding_next'
            ORDER BY c.relname,a.attnum""",self.schema, rel_names)
        columns = [[r['relname'].removeprefix(active_prefix+'_') if active_prefix else r['relname'],*list(r)[1:]] for r in rows]
        semantics = []
        for name in SHARD_TABLE_ORDER:
            relation = fq_ident(self.schema, f'{active_prefix}_{name}' if active_prefix else name)
            constraints = await conn.fetch("""SELECT c.contype::text, pg_get_constraintdef(c.oid,true) AS definition,
                c.convalidated, rn.nspname AS ref_schema, rc.relname AS ref_table
                FROM pg_constraint c LEFT JOIN pg_class rc ON rc.oid=c.confrelid
                LEFT JOIN pg_namespace rn ON rn.oid=rc.relnamespace WHERE c.conrelid=$1::regclass
                AND c.contype IN ('p','u','c','f')""", relation)
            definitions = []
            for c in constraints:
                definition = c['definition']
                if c['contype']=='f':
                    ref = c['ref_table'].removeprefix(active_prefix+'_') if active_prefix else c['ref_table']
                    if c['ref_schema']!=self.schema or ref not in SHARD_TABLE_ORDER:
                        continue  # Shared bank/control references intentionally remain outside the shard.
                    definition = re.sub(r'REFERENCES [^(]+\(', f'REFERENCES {quote_ident(ref)}(', definition, count=1)
                definitions.append([c['contype'], definition, c['convalidated']])
            indexes = await conn.fetch("""SELECT
                ARRAY(SELECT pg_get_indexdef(i.indexrelid,k,true) FROM generate_series(1,i.indnkeyatts) k) AS keys,
                i.indclass::text, i.indcollation::text, i.indnullsnotdistinct,
                pg_get_expr(i.indpred,i.indrelid) AS predicate
                FROM pg_index i WHERE i.indrelid=$1::regclass AND i.indisunique AND i.indisvalid""", relation)
            semantics.append([name, sorted(definitions, key=lambda x: json.dumps(x)),
                              sorted([list(i) for i in indexes], key=lambda x: json.dumps(x))])
        return [columns, semantics]

    async def preflight(self, conn: Any) -> None:
        # An isolated shard cannot preserve cross-bank parent references.
        for t in self.tables.values():
            for fk in t.fks:
                parent = self.tables[fk['ref_table']]
                join = ' AND '.join(f's.{quote_ident(a)}=p.{quote_ident(b)}' for a,b in zip(fk['local_cols'],fk['ref_cols'],strict=True))
                if await conn.fetchval(f'''SELECT EXISTS(SELECT 1 FROM {t.relation()} s
                    JOIN {parent.relation()} p ON {join} WHERE {t.predicate()} AND NOT ({parent.predicate('p')}))''', self.bank):
                    raise ValueError(f'Cross-bank foreign key in {t.name} cannot be isolated')
        mu_rel = (
            self.tables['memory_units'].relation()
            if 'memory_units' in self.tables
            else fq_ident(self.schema, f'{self.source_prefix}_memory_units' if self.source_prefix else 'memory_units')
        )
        if await conn.fetchval('''SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid=$1::regclass
            AND tgname='hindsight_reembed' AND NOT tgisinternal)''', mu_rel):
            raise ValueError('Finish reembedding before online promotion')
        mwm = await conn.fetchval("SELECT pg_size_bytes(current_setting('maintenance_work_mem'))")
        if mwm is not None and int(mwm) <= LOW_MAINTENANCE_WORK_MEM_BYTES:
            logger.warning(
                'PostgreSQL maintenance_work_mem is %s (<= 64MB); large HNSW vector index builds during online '
                'promotion may spill to disk and exceed the 15min timeout. Consider raising maintenance_work_mem '
                '(e.g. 1GB-4GB) with a bounded autovacuum_work_mem (e.g. 64MB-256MB).',
                await conn.fetchval('SHOW maintenance_work_mem'),
            )

    @asynccontextmanager
    async def _acquire_slot(self, conn: Any) -> AsyncIterator[int]:
        slot = None
        for i in range(self.config.max_concurrent_migrations):
            if await conn.fetchval('SELECT pg_try_advisory_lock($1,$2)', SLOTS, i):
                slot = i
                break
        if slot is None:
            raise TimeoutError('Cluster promotion slots are occupied; retry later')
        try:
            yield slot
        finally:
            await conn.fetchval('SELECT pg_advisory_unlock($1,$2)', SLOTS, slot)

    async def _resume_deferred_cutover(self, conn: Any, row: Any) -> dict:
        self.load(row)
        self.tables = await catalog(conn, self.schema, self.prefix, source_prefix=self.source_prefix)
        try:
            for _ in range(100):
                async with conn.transaction(isolation='repeatable_read'):
                    n = await self.consume(conn)
                if n < BATCH_SIZE:
                    break
            await self.cutover(conn)
            await self.cleanup(conn)
            return {'bank_id': self.bank, 'backend': 'sharded', 'table_prefix': self.prefix}
        except CutoverDeferred:
            return await self.defer(conn)
        except BaseException as exc:
            current = await self.state(conn)
            if current and current['backend'] in {'shared', 'pooled'} and not isinstance(exc, asyncio.CancelledError):
                await self.abort(conn, str(exc))
            raise

    async def _handle_existing_state(self, conn: Any) -> dict | None:
        row = await self.state(conn)
        if not row:
            return None
        if row['backend'] == 'sharded':
            if row['migration_state'] == 'cleaning_up':
                self.load(row)
                await self.cleanup(conn)
            return {'bank_id': self.bank, 'backend': 'sharded'}
        if row['migration_state'] == 'catching_up' and decode(row['progress']).get('cutover_deferred'):
            return await self._resume_deferred_cutover(conn, row)
        if row['migration_state'] == 'failed' and not row['promotion_prefix']:
            await conn.execute(
                f"UPDATE {ROUTES_TABLE} SET migration_state='idle' WHERE tenant_schema=$1 AND bank_id=$2",
                self.schema,
                self.bank,
            )
            row = await self.state(conn)
        if row and row['migration_state'] != 'idle':
            self.load(row)
            await self.abort(conn, 'Recovered interrupted pre-cutover attempt')
            return {'bank_id': self.bank, 'backend': row['backend'], 'migration_state': 'failed'}
        if row and row['policy'] == 'pinned_shared':
            raise ValueError('Bank is pinned_shared; change policy explicitly before promoting')
        return None

    async def _admit_promotion(self, conn: Any, *, automatic: bool) -> None:
        async with session_lock(conn, ADMISSION, 0):
            async with conn.transaction():
                capacity = (await self.store._route_store.count_total_capacity(conn))['total']
                if capacity >= self.config.max_sharded_banks:
                    if automatic:
                        raise ValueError('Automatic shard capacity circuit breaker is open')
                    logger.warning('Manual promotion exceeds automatic shard capacity cap')
                await conn.execute(
                    f'''INSERT INTO {ROUTES_TABLE} (tenant_schema,bank_id,backend)
                        VALUES($1,$2,'shared') ON CONFLICT DO NOTHING''',
                    self.schema,
                    self.bank,
                )
                for _ in range(32):
                    if not await conn.fetchval(
                        f"SELECT EXISTS(SELECT 1 FROM {ROUTES_TABLE} WHERE tenant_schema=$1 AND (table_prefix=$2 OR promotion_prefix=$2))",
                        self.schema,
                        self.prefix,
                    ):
                        break
                    self.prefix = 'bank_' + secrets.token_hex(4)
                else:
                    raise RuntimeError('Cannot reserve a unique promotion prefix')
                reserved = await conn.fetchrow(
                    f'''UPDATE {ROUTES_TABLE} SET migration_state='preparing',promotion_prefix=$3,
                        promotion_source_prefix=COALESCE(table_prefix, ''),
                        attempt_id=$4,capture_ready=false,progress='{{}}',last_error=NULL,retry_after=NULL,
                        updated_at=clock_timestamp()
                        WHERE tenant_schema=$1 AND bank_id=$2
                          AND backend IN ('shared', 'pooled') AND policy<>'pinned_shared'
                        RETURNING backend, table_prefix, promotion_source_prefix''',
                    self.schema,
                    self.bank,
                    self.prefix,
                    self.attempt,
                )
                if reserved is None:
                    raise ValueError('Bank route or pinned policy changed before admission')
                self.source_prefix = reserved['promotion_source_prefix'] or None

    async def _execute_promotion(self, conn: Any) -> dict:
        try:
            await self.prepare(conn)
            await self.copy_and_verify(conn)
            await self.cutover(conn)
            await self.cleanup(conn)
        except CutoverDeferred:
            return await self.defer(conn)
        except BaseException as exc:
            row = await self.state(conn)
            if row and row['backend'] in {'shared', 'pooled'}:
                # Cancellation leaves a durable attempt; a fresh owner aborts it safely.
                if not isinstance(exc, asyncio.CancelledError):
                    backoff = (
                        DDL_FAILURE_BACKOFF
                        if row['migration_state'] == 'preparing'
                        and isinstance(exc, (asyncpg.LockNotAvailableError, asyncpg.QueryCanceledError))
                        else FAILURE_BACKOFF
                    )
                    await self.abort(conn, str(exc), backoff=backoff)
            elif row:
                await conn.execute(
                    f'UPDATE {ROUTES_TABLE} SET last_error=$3 WHERE tenant_schema=$1 AND bank_id=$2',
                    self.schema,
                    self.bank,
                    str(exc),
                )
            raise
        return {'bank_id': self.bank, 'backend': 'sharded', 'table_prefix': self.prefix}

    async def run(self, bank: str, schema: str = 'public', *, dry_run: bool = False, automatic: bool = False) -> dict:
        dsn = await self.validate()  # no metadata/DDL artifacts before topology validation
        self.bank, self.schema = bank, schema
        conn = await asyncpg.connect(dsn, statement_cache_size=0)
        try:
            if dry_run:
                return await self.report(conn, bank, schema)
            await self.store._ensure_route_table_ready()
            async with AsyncExitStack() as stack:
                await stack.enter_async_context(session_lock(conn, OWNER, _advisory_key(schema, bank)))
                await stack.enter_async_context(self._acquire_slot(conn))
                existing = await self._handle_existing_state(conn)
                if existing is not None:
                    return existing
                if not await conn.fetchval(f'SELECT EXISTS(SELECT 1 FROM {fq_ident(schema,"banks")} WHERE bank_id=$1)', bank):
                    raise ValueError(f'Bank {bank!r} does not exist')
                current_row = await self.state(conn)
                self.source_prefix = (
                    current_row['table_prefix']
                    if current_row and current_row['backend'] == 'pooled' and current_row['table_prefix']
                    else None
                )
                self.prefix, self.attempt = 'bank_' + secrets.token_hex(4), secrets.token_hex(16)
                self.tables = await catalog(conn, schema, self.prefix, source_prefix=self.source_prefix)
                await self.preflight(conn)
                await self._admit_promotion(conn, automatic=automatic)
                self.tables = await catalog(conn, schema, self.prefix, source_prefix=self.source_prefix)
                return await self._execute_promotion(conn)
        finally:
            await conn.close()

    def load(self, row: Any) -> None:
        self.prefix = row['promotion_prefix'] or row['table_prefix'] or ''
        self.attempt = row['attempt_id'] or ''
        self.progress = decode(row['progress'])
        promo_src = row['promotion_source_prefix'] if 'promotion_source_prefix' in row else None
        if promo_src is not None:
            self.source_prefix = promo_src or None
        elif row['backend'] == 'pooled' and row['table_prefix']:
            self.source_prefix = row['table_prefix']
        else:
            self.source_prefix = None

    async def _yield_blocking_autovacuum(self, conn: Any, relation: str | None) -> bool:
        if not relation:
            return False
        try:
            rows = await conn.fetch(
                """SELECT DISTINCT a.pid, a.query
                   FROM pg_locks l
                   JOIN pg_stat_activity a ON a.pid = l.pid
                   WHERE l.relation = $1::regclass
                     AND l.granted
                     AND a.backend_type = 'autovacuum worker'""",
                relation,
            )
        except Exception:
            return False
        canceled = False
        for r in rows:
            query = r['query'] or ''
            query_lower = query.lower()
            if not query or '<insufficient privilege>' in query_lower or 'to prevent wraparound' in query_lower:
                logger.warning(
                    'Trigger DDL on %s blocked by anti-wraparound or uninspectable autovacuum (pid=%s); waiting',
                    relation,
                    r['pid'],
                )
                continue
            try:
                if await conn.fetchval('SELECT pg_cancel_backend($1)', r['pid']):
                    canceled = True
                    logger.warning('Canceled regular autovacuum (pid=%s) blocking trigger DDL on %s', r['pid'], relation)
            except Exception as exc:
                logger.warning('Trigger DDL on %s blocked by autovacuum (pid=%s); cancel skipped: %s', relation, r['pid'], exc)
        return canceled

    async def ddl(
        self,
        conn: Any,
        sql: str,
        *,
        relation: str | None = None,
        transactional: bool = True,
        statement_timeout: str = '500ms',
    ) -> None:
        deadline = time.monotonic() + DDL_BUDGET
        autovacuum_checked = False
        for attempt in range(DDL_RETRIES):
            try:
                if transactional:
                    async with conn.transaction():
                        await conn.execute("SET LOCAL lock_timeout='50ms'")
                        await conn.execute(f"SET LOCAL statement_timeout='{statement_timeout}'")
                        await conn.execute(sql)
                else:
                    await conn.execute("SET lock_timeout='50ms'")
                    await conn.execute(f"SET statement_timeout='{statement_timeout}'")
                    try:
                        await conn.execute(sql)
                    finally:
                        await conn.execute('RESET lock_timeout')
                        await conn.execute('RESET statement_timeout')
                return
            except (asyncpg.LockNotAvailableError, asyncpg.QueryCanceledError) as exc:
                if isinstance(exc, asyncpg.LockNotAvailableError) and not autovacuum_checked:
                    autovacuum_checked = True
                    await self._yield_blocking_autovacuum(conn, relation)
                remaining = deadline - time.monotonic()
                if attempt == DDL_RETRIES - 1 or remaining <= 0:
                    raise
                delay = min(0.025 * (1.5 ** attempt), 0.15) + secrets.randbelow(50) / 1000
                await asyncio.sleep(min(delay, remaining))

    async def _active_promotion_banks(self, conn: Any) -> list[str]:
        rows = await conn.fetch(
            f'''SELECT bank_id FROM {ROUTES_TABLE}
                WHERE tenant_schema=$1
                  AND backend IN ('shared', 'pooled')
                  AND COALESCE(promotion_source_prefix, COALESCE(table_prefix, '')) = $2
                  AND migration_state IN ('preparing','backfilling','catching_up','cutting_over')
                ORDER BY bank_id''',
            self.schema,
            self._source_prefix_key(),
        )
        return [r['bank_id'] for r in rows]

    async def _install_trigger_function(self, conn: Any, t: Table, active_banks: list[str]) -> str:
        function = self._capture_function(t.name)
        declare = 'DECLARE v_bank_id text; ' if not t.direct and active_banks else ''
        await conn.execute(
            f'CREATE OR REPLACE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql '
            f'AS $capture$ {declare}BEGIN {self.trigger_body(t, active_banks)} END $capture$'
        )
        return function

    def emit(self, table: Table, alias: str, bank_expr: str, op: str) -> str:
        src_filter = quote_literal(self._source_prefix_key())
        return f'''INSERT INTO {LEDGER}(tenant_schema,bank_id,attempt_id,table_name,op,row_pk)
            SELECT TG_TABLE_SCHEMA,r.bank_id,r.attempt_id,'{table.name}','{op}',{table.key(alias)}
            FROM {ROUTES_TABLE} r WHERE r.tenant_schema=TG_TABLE_SCHEMA AND r.bank_id={bank_expr}
              AND r.backend IN ('shared','pooled')
              AND COALESCE(r.promotion_source_prefix, COALESCE(r.table_prefix, ''))={src_filter}
              AND r.migration_state IN ('preparing','backfilling','catching_up','cutting_over');'''

    def _indirect_emit_lines(self, t: Table, alias: str, active_array: str | None) -> list[str]:
        parent_base, col = ('memory_units', 'unit_id') if t.name == 'unit_entities' else ('entities', 'entity_id_1')
        parent_rel = fq_ident(self.schema, f'{self.source_prefix}_{parent_base}' if self.source_prefix else parent_base)
        op = 'D' if alias == 'OLD' else 'U'
        src_filter = quote_literal(self._source_prefix_key())
        parent_lookup = f'(SELECT p.bank_id FROM {parent_rel} p WHERE p.id={alias}.{col})'
        cascade_lookup = (
            f"(SELECT d.bank_id FROM {LEDGER} d JOIN {ROUTES_TABLE} r "
            f"ON r.tenant_schema=d.tenant_schema AND r.bank_id=d.bank_id AND r.attempt_id=d.attempt_id "
            f"WHERE d.tenant_schema=TG_TABLE_SCHEMA AND d.table_name='{t.name}' "
            f"AND d.row_pk={t.key(alias)} AND r.backend IN ('shared','pooled') "
            f"AND COALESCE(r.promotion_source_prefix, COALESCE(r.table_prefix, ''))={src_filter} LIMIT 1)"
        )
        if not active_array:
            bank_expr = f'COALESCE({parent_lookup},{cascade_lookup})' if alias == 'OLD' else parent_lookup
            return [self.emit(t, alias, bank_expr, op)]
        lines = [f'SELECT p.bank_id INTO v_bank_id FROM {parent_rel} p WHERE p.id={alias}.{col};']
        if alias == 'OLD':
            # Cascades may already have removed the parent; only short-circuit when the
            # parent is still present and definitely belongs to an unrelated shared bank.
            lines.append(
                f'IF v_bank_id IS NULL THEN\n'
                f'  {self.emit(t, alias, cascade_lookup, op)}\n'
                f'ELSIF v_bank_id = ANY({active_array}) THEN\n'
                f'  {self.emit(t, alias, "v_bank_id", op)}\n'
                f'END IF;'
            )
        else:
            lines.append(
                f'IF v_bank_id IS NOT NULL AND v_bank_id = ANY({active_array}) THEN\n'
                f'  {self.emit(t, alias, "v_bank_id", op)}\n'
                f'END IF;'
            )
        return lines

    def trigger_body(self, t: Table, active_banks: list[str] | None = None) -> str:
        # Parent BEFORE capture owns cascade attribution while OLD parents still exist.
        active_array = (
            'ARRAY[' + ','.join(quote_literal(b) for b in active_banks) + ']::text[]'
            if active_banks
            else None
        )
        src_filter = quote_literal(self._source_prefix_key())
        lines: list[str] = []
        if t.direct and active_array:
            lines.append(
                f"IF TG_OP='INSERT' THEN\n"
                f"  IF NOT (NEW.bank_id = ANY({active_array})) THEN RETURN NEW; END IF;\n"
                f"ELSIF TG_OP='DELETE' THEN\n"
                f"  IF NOT (OLD.bank_id = ANY({active_array})) THEN RETURN OLD; END IF;\n"
                f"ELSIF NOT (OLD.bank_id = ANY({active_array}) OR NEW.bank_id = ANY({active_array})) THEN\n"
                f"  RETURN NEW;\n"
                f"END IF;"
            )
        for alias, condition in [('OLD', "TG_OP IN ('DELETE','UPDATE')"), ('NEW', "TG_OP IN ('INSERT','UPDATE')")]:
            lines.append(f'IF {condition} THEN')
            if t.direct:
                lines.append(self.emit(t, alias, f'{alias}.bank_id', 'D' if alias == 'OLD' else 'U'))
            else:
                lines.extend(self._indirect_emit_lines(t, alias, active_array))
            if alias == 'OLD' and t.direct:
                for child in self.tables.values():
                    for fk in child.fks:
                        if fk['ref_table'] != t.name:
                            continue
                        predicate = ' AND '.join(f'c.{quote_ident(a)}=OLD.{quote_ident(b)}' for a, b in zip(fk['local_cols'], fk['ref_cols'], strict=True))
                        changed = ' OR '.join(f'OLD.{quote_ident(c)} IS DISTINCT FROM NEW.{quote_ident(c)}' for c in set(fk['ref_cols']) | {'bank_id'})
                        lines.append(f'''IF TG_OP='DELETE' OR ({changed}) THEN
                          INSERT INTO {LEDGER}(tenant_schema,bank_id,attempt_id,table_name,op,row_pk)
                          SELECT TG_TABLE_SCHEMA,r.bank_id,r.attempt_id,'{child.name}','D',{child.key('c')}
                          FROM {child.relation()} c JOIN {ROUTES_TABLE} r ON r.tenant_schema=TG_TABLE_SCHEMA
                          AND r.bank_id=OLD.bank_id AND r.backend IN ('shared','pooled')
                          AND COALESCE(r.promotion_source_prefix, COALESCE(r.table_prefix, ''))={src_filter}
                          AND r.migration_state IN ('preparing','backfilling','catching_up','cutting_over') WHERE {predicate};
                          END IF;''')
            lines.append('END IF;')
        return '\n'.join(lines) + "\nIF TG_OP='DELETE' THEN RETURN OLD; END IF; RETURN NEW;"

    async def prepare(self, conn: Any) -> None:
        await provision_bank_tables(
            conn,
            BankRoute(self.schema, self.bank, 'sharded', self.prefix),
            defer_vector_index=True,
            defer_secondary_indexes=True,
        )
        self.progress['schema_signature'] = await self.schema_signature(conn)
        if self.progress['schema_signature'] != await self.schema_signature(conn, target=True):
            raise RuntimeError('Source/shadow schema constraint parity failed')
        async with session_lock(conn, ADMISSION, _advisory_key(self.schema, f'trigger_registry:{self._source_prefix_key()}')):
            active_banks = await self._active_promotion_banks(conn)
            if self.bank not in active_banks:
                active_banks = sorted({*active_banks, self.bank})
            for t in self.tables.values():
                function = await self._install_trigger_function(conn, t, active_banks)
                exists = await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=$1::regclass AND tgname='omh_promotion_capture')",
                    t.relation(),
                )
                if not exists:
                    await self.ddl(
                        conn,
                        f'CREATE TRIGGER omh_promotion_capture BEFORE INSERT OR UPDATE OR DELETE '
                        f'ON {t.relation()} FOR EACH ROW EXECUTE FUNCTION {function}()',
                        relation=t.relation(),
                    )
        async with session_lock(conn, FENCE, _advisory_key(self.schema, self.bank)):
            async with conn.transaction():
                await conn.execute(
                    f'UPDATE {ROUTES_TABLE} SET capture_ready=true WHERE tenant_schema=$1 AND bank_id=$2 AND attempt_id=$3',
                    self.schema,
                    self.bank,
                    self.attempt,
                )
                await self.save(conn, 'backfilling')

    async def key_page(self, conn: Any, t: Table, cursor: Any, *, union: bool) -> list:
        pk = ','.join(quote_ident(c) for c in t.pk)
        # Native typed tuple ordering; push cursor bounds into each indexed branch
        # via LATERAL so PostgreSQL seeks directly to the cursor in O(log N) instead
        # of rescanning from the beginning of the primary key on every page.
        order = t.ordering('s')
        predicate = t.predicate()
        if cursor is None:
            if union:
                sql = f'''SELECT {t.key()} AS pk FROM (
                    (SELECT {pk} FROM {t.relation()} s WHERE {predicate} ORDER BY {order} LIMIT $2)
                    UNION
                    (SELECT {pk} FROM {t.relation(True)} s ORDER BY {order} LIMIT $2)
                ) s ORDER BY {order} LIMIT $2'''
            else:
                sql = f'SELECT {t.key()} AS pk FROM (SELECT {pk} FROM {t.relation()} s WHERE {predicate} ORDER BY {order} LIMIT $2) s'
            rows = await conn.fetch(sql, self.bank, BATCH_SIZE)
            return [decode(r['pk']) for r in rows]
        after = f'ROW({order}) > ROW({t.ordering("c")})'
        if union:
            body = f'''SELECT {pk} FROM (
                (SELECT {pk} FROM {t.relation()} s WHERE {predicate} AND {after} ORDER BY {order} LIMIT $3)
                UNION
                (SELECT {pk} FROM {t.relation(True)} s WHERE {after} ORDER BY {order} LIMIT $3)
            ) u ORDER BY {t.ordering("u")} LIMIT $3'''
        else:
            body = f'SELECT {pk} FROM {t.relation()} s WHERE {predicate} AND {after} ORDER BY {order} LIMIT $3'
        rows = await conn.fetch(
            f'SELECT {t.key()} AS pk FROM jsonb_populate_record(NULL::{t.relation()}, $2::jsonb) c, LATERAL ({body}) s',
            self.bank,
            json.dumps(cursor),
            BATCH_SIZE,
        )
        return [decode(r['pk']) for r in rows]

    async def _page_has_mismatch(self, conn: Any, t: Table, key_json: str) -> bool:
        cols = ','.join(quote_ident(c) for c in t.columns)
        return bool(
            await conn.fetchval(
                f'''SELECT EXISTS((SELECT {cols} FROM {t.relation()} s WHERE {t.match('s','$1')} AND {t.predicate('s','$2')}
                EXCEPT SELECT {cols} FROM {t.relation(True)} s WHERE {t.match('s','$1')}) UNION ALL
                (SELECT {cols} FROM {t.relation(True)} s WHERE {t.match('s','$1')}
                EXCEPT SELECT {cols} FROM {t.relation()} s WHERE {t.match('s','$1')} AND {t.predicate('s','$2')}))''',
                key_json,
                self.bank,
            )
        )

    async def _verify_reconciled(self, conn: Any, keys: dict[str, set[str]]) -> None:
        for t in self.tables.values():
            if not keys[t.name]:
                continue
            arg = '[' + ','.join(keys[t.name]) + ']'
            if await self._page_has_mismatch(conn, t, arg):
                raise RuntimeError(f'Reconciliation validation failed: {t.name}')

    async def reconcile(self, conn: Any, dirty: dict[str, list]) -> None:
        keys = {n:{json.dumps(k,sort_keys=True) for k in dirty.get(n,[])} for n in self.tables}
        # Active/invalidated physical moves must be reconciled together.
        for name in ('memory_units','invalidated_memory_units'):
            keys[name].update(keys['memory_units'] | keys['invalidated_memory_units'])
        changed = True
        while changed:
            changed = False
            for name,t in self.tables.items():
                if not keys[name]:
                    continue
                arg = '['+','.join(keys[name])+']'
                for fk in t.fks:
                    p = self.tables[fk['ref_table']]
                    join = ' AND '.join(f's.{quote_ident(a)}=p.{quote_ident(b)}' for a,b in zip(fk['local_cols'],fk['ref_cols'],strict=True))
                    found = await conn.fetch(
                        f'SELECT DISTINCT {p.key("p")} pk FROM {t.relation()} s '
                        f'JOIN {p.relation()} p ON {join} '
                        f'WHERE {t.match("s","$1")} AND {t.predicate("s","$2")} '
                        f'AND NOT EXISTS (SELECT 1 FROM {p.relation(True)} tp WHERE {p.same_key("tp","p")})',
                        arg,
                        self.bank,
                    )
                    before = len(keys[p.name])
                    keys[p.name].update(json.dumps(decode(r['pk']),sort_keys=True) for r in found)
                    changed |= len(keys[p.name])!=before
                # Do not enumerate unchanged parents' or absent parents' dependents.
                # Source FK constraints prove a dependent cannot still reference an
                # absent parent. Target CASCADE removes its old dependents. A child
                # moved to another parent has its own captured dirty key; it is either
                # already reconciled to that parent or remains pending for a later batch.
        await conn.execute('SET CONSTRAINTS ALL DEFERRED')
        # Delete source-absent children before parents; upsert present parents before children.
        for t in reversed(list(self.tables.values())):
            if keys[t.name]:
                arg = '['+','.join(keys[t.name])+']'
                await conn.execute(f'''DELETE FROM {t.relation(True)} s WHERE {t.match('s','$1')}
                    AND NOT EXISTS(SELECT 1 FROM {t.relation()} p WHERE {t.same_key('p','s')} AND {t.predicate('p','$2')})''',arg,self.bank)
        for t in self.tables.values():
            if not keys[t.name]:
                continue
            arg = '['+','.join(keys[t.name])+']'
            columns = ','.join(quote_ident(c) for c in t.columns)
            pk = ','.join('('+e+')' for e in t.index_keys)
            updates = ','.join(f'{quote_ident(c)}=EXCLUDED.{quote_ident(c)}' for c in t.columns if c not in t.pk)
            conflict = f'DO UPDATE SET {updates}' if updates else 'DO NOTHING'
            await conn.execute(f'''INSERT INTO {t.relation(True)} ({columns}) OVERRIDING SYSTEM VALUE
                SELECT {columns} FROM {t.relation()} s WHERE {t.match('s','$1')} AND {t.predicate('s','$2')}
                ON CONFLICT ({pk}) {conflict}''',arg,self.bank)
            for identity in t.identities:
                sequence = await conn.fetchval('SELECT pg_get_serial_sequence($1,$2)',t.relation(True),identity)
                if sequence:
                    await conn.fetchval(f"""SELECT setval($1::regclass,GREATEST(
                        (SELECT last_value FROM {sequence}),COALESCE((SELECT max({quote_ident(identity)})
                        FROM {t.relation()} s WHERE {t.match('s','$2')}),1)),true)""",sequence,arg)
        await self._verify_reconciled(conn, keys)

    async def consume(self, conn: Any, *, final: bool = False) -> int:
        rows = await conn.fetch(f'''SELECT delta_id,table_name,row_pk FROM {LEDGER}
            WHERE tenant_schema=$1 AND bank_id=$2 AND attempt_id=$3 ORDER BY delta_id LIMIT $4''',
            self.schema,self.bank,self.attempt,BATCH_SIZE+1 if final else BATCH_SIZE)
        if final and len(rows)>BATCH_SIZE:
            raise TimeoutError('Final dirty tail exceeds cutover budget; retry catch-up')
        dirty = defaultdict(list)
        for r in rows:
            dirty[r['table_name']].append(decode(r['row_pk']))
        if rows:
            await self.reconcile(conn,dirty)
            await conn.execute(f'DELETE FROM {LEDGER} WHERE delta_id=ANY($1::bigint[]) AND attempt_id=$2',
                               [r['delta_id'] for r in rows],self.attempt)
        return len(rows)

    async def _table_blocks(self, conn: Any, t: Table) -> int:
        blocks = await conn.fetchval(
            "SELECT pg_relation_size($1::regclass) / current_setting('block_size')::bigint",
            t.relation(),
        )
        return int(blocks or 0)

    async def _table_relfilenode(self, conn: Any, t: Table) -> int:
        node = await conn.fetchval(
            'SELECT relfilenode::bigint FROM pg_class WHERE oid = $1::regclass',
            t.relation(),
        )
        return int(node or 0)

    def _ctid_scan_start(self, state: Any, current_node: int, table_name: str, phase: str) -> int:
        if isinstance(state, dict):
            saved_node = state.get('relfilenode')
            if saved_node is not None and saved_node != current_node:
                logger.warning(
                    'Table %s relfilenode changed (%s -> %s); restarting %s ctid scan',
                    table_name,
                    saved_node,
                    current_node,
                    phase,
                )
                return 0
            block = state.get('block', 0)
            return block if isinstance(block, int) and not isinstance(block, bool) and block >= 0 else 0
        return state if isinstance(state, int) and not isinstance(state, bool) and state >= 0 else 0

    async def _target_key_page(self, conn: Any, t: Table, cursor: Any) -> list:
        pk = ','.join(quote_ident(c) for c in t.pk)
        order = t.ordering('s')
        if cursor is None:
            rows = await conn.fetch(
                f'SELECT {t.key()} AS pk FROM (SELECT {pk} FROM {t.relation(True)} s ORDER BY {order} LIMIT $1) s',
                BATCH_SIZE,
            )
            return [decode(r['pk']) for r in rows]
        after = f'ROW({order}) > ROW({t.ordering("c")})'
        rows = await conn.fetch(
            f'SELECT {t.key()} AS pk FROM jsonb_populate_record(NULL::{t.relation(True)}, $1::jsonb) c, '
            f'LATERAL (SELECT {pk} FROM {t.relation(True)} s WHERE {after} ORDER BY {order} LIMIT $2) s',
            json.dumps(cursor),
            BATCH_SIZE,
        )
        return [decode(r['pk']) for r in rows]

    async def _copy_block(self, conn: Any, t: Table, block: int, end_block: int) -> None:
        columns = ','.join(quote_ident(c) for c in t.columns)
        s_cols = ','.join(f's.{quote_ident(c)}' for c in t.columns)
        fk_guards = []
        for fk in t.fks:
            if fk['ref_table'] == t.name:
                continue
            p = self.tables[fk['ref_table']]
            null_ok = ' OR '.join(f's.{quote_ident(a)} IS NULL' for a in fk['local_cols'])
            join = ' AND '.join(
                f'tp.{quote_ident(b)}=s.{quote_ident(a)}'
                for a, b in zip(fk['local_cols'], fk['ref_cols'], strict=True)
            )
            fk_guards.append(f'({null_ok} OR EXISTS (SELECT 1 FROM {p.relation(True)} tp WHERE {join}))')
        fk_sql = (' AND ' + ' AND '.join(fk_guards)) if fk_guards else ''
        async with conn.transaction(isolation='repeatable_read'):
            await conn.execute('SET LOCAL synchronous_commit = off')
            await conn.execute(
                f'''INSERT INTO {t.relation(True)} ({columns}) OVERRIDING SYSTEM VALUE
                    SELECT {s_cols} FROM {t.relation()} s
                    WHERE {t.predicate()}
                      AND s.ctid >= ('(' || $2::bigint || ',1)')::tid
                      AND s.ctid < ('(' || $3::bigint || ',1)')::tid{fk_sql}
                    ON CONFLICT DO NOTHING''',
                self.bank,
                block,
                end_block,
            )
            await self.save(conn, 'backfilling')

    async def _sync_target_identities(self, conn: Any, t: Table) -> None:
        for identity in t.identities:
            sequence = await conn.fetchval('SELECT pg_get_serial_sequence($1,$2)', t.relation(True), identity)
            if sequence:
                await conn.fetchval(
                    f'SELECT setval($1::regclass, GREATEST((SELECT last_value FROM {sequence}), '
                    f'COALESCE((SELECT max({quote_ident(identity)}) FROM {t.relation(True)}), 1)), true)',
                    sequence,
                )

    async def _copy_table(self, conn: Any, t: Table) -> None:
        state = self.progress.get('copy', {}).get(t.name)
        if state == 'done':
            return
        relfilenode = await self._table_relfilenode(conn, t)
        block = self._ctid_scan_start(state, relfilenode, t.name, 'copy')
        while True:
            total_blocks = await self._table_blocks(conn, t)
            while block < total_blocks:
                end_block = min(block + COPY_BLOCK_RANGE, total_blocks)
                self.progress.setdefault('copy', {})[t.name] = {'block': end_block, 'relfilenode': relfilenode}
                await self._copy_block(conn, t, block, end_block)
                block = end_block
                await asyncio.sleep(0)
            current_node = await self._table_relfilenode(conn, t)
            if current_node != relfilenode:
                logger.warning(
                    'Table %s relfilenode changed (%s -> %s) during copy; restarting ctid scan',
                    t.name,
                    relfilenode,
                    current_node,
                )
                relfilenode, block = current_node, 0
                self.progress.setdefault('copy', {})[t.name] = {'block': 0, 'relfilenode': relfilenode}
                await self.save(conn, 'backfilling')
                continue
            await self._sync_target_identities(conn, t)
            self.progress.setdefault('copy', {})[t.name] = 'done'
            await self.save(conn, 'backfilling')
            return

    async def _verify_target_phantoms(self, conn: Any, t: Table, cursor: Any) -> None:
        while True:
            async with conn.transaction(isolation='repeatable_read'):
                page = await self._target_key_page(conn, t, cursor)
                if page:
                    key_json = '[' + ','.join(json.dumps(k, sort_keys=True) for k in page) + ']'
                    phantoms = await conn.fetch(
                        f'''SELECT {t.key('dst')} AS pk
                            FROM jsonb_populate_recordset(NULL::{t.relation(True)}, $1::jsonb) dst
                            WHERE NOT EXISTS (SELECT 1 FROM {t.relation()} s WHERE {t.same_key('s', 'dst')})''',
                        key_json,
                    )
                    if phantoms:
                        await self.reconcile(conn, {t.name: [decode(r['pk']) for r in phantoms]})
                    cursor = page[-1]
                    self.progress.setdefault('verify', {})[t.name] = {'phase': 'target', 'cursor': cursor}
                else:
                    self.progress.setdefault('verify', {})[t.name] = {'phase': 'source_scan', 'block': 0}
                await self.save(conn, 'catching_up')
            if not page:
                break
            await asyncio.sleep(0)

    async def _verify_source_blocks(self, conn: Any, t: Table) -> None:
        s_cols = ','.join(f's.{quote_ident(c)}' for c in t.columns)
        dst_cols = ','.join(f'dst.{quote_ident(c)}' for c in t.columns)
        relfilenode = await self._table_relfilenode(conn, t)
        state = self.progress.get('verify', {}).get(t.name)
        block = self._ctid_scan_start(state, relfilenode, t.name, 'verify')
        while True:
            total_blocks = await self._table_blocks(conn, t)
            while block < total_blocks:
                end_block = min(block + COPY_BLOCK_RANGE, total_blocks)
                rows = await conn.fetch(
                    f'''SELECT {t.key('s')} AS pk FROM {t.relation()} s
                        WHERE {t.predicate()}
                          AND s.ctid >= ('(' || $2::bigint || ',1)')::tid
                          AND s.ctid < ('(' || $3::bigint || ',1)')::tid
                          AND NOT EXISTS (
                              SELECT 1 FROM {t.relation(True)} dst
                              WHERE {t.same_key('dst', 's')}
                                AND NOT EXISTS (SELECT {s_cols} EXCEPT SELECT {dst_cols})
                          )''',
                    self.bank,
                    block,
                    end_block,
                )
                pks = [decode(r['pk']) for r in rows]
                for i in range(0, len(pks), BATCH_SIZE):
                    async with conn.transaction(isolation='repeatable_read'):
                        await self.reconcile(conn, {t.name: pks[i : i + BATCH_SIZE]})
                        await self.save(conn, 'catching_up')
                    await asyncio.sleep(0)
                block = end_block
                self.progress.setdefault('verify', {})[t.name] = {
                    'phase': 'source_scan',
                    'block': block,
                    'relfilenode': relfilenode,
                }
                await self.save(conn, 'catching_up')
            current_node = await self._table_relfilenode(conn, t)
            if current_node != relfilenode:
                logger.warning(
                    'Table %s relfilenode changed (%s -> %s) during verify; restarting ctid scan',
                    t.name,
                    relfilenode,
                    current_node,
                )
                relfilenode, block = current_node, 0
                self.progress.setdefault('verify', {})[t.name] = {
                    'phase': 'source_scan',
                    'block': 0,
                    'relfilenode': relfilenode,
                }
                await self.save(conn, 'catching_up')
                continue
            self.progress.setdefault('verify', {})[t.name] = 'done'
            await self.save(conn, 'catching_up')
            return

    async def _verify_table(self, conn: Any, t: Table) -> None:
        state = self.progress.get('verify', {}).get(t.name)
        if state == 'done':
            return
        # Phase 1: check target PK pages for phantom rows deleted from source (PK Index-Only Scan).
        if not isinstance(state, dict) or state.get('phase') not in ('source_scan', 'source_missing'):
            cursor = state.get('cursor') if isinstance(state, dict) else state
            await self._verify_target_phantoms(conn, t, cursor)
        # Phase 2: sequentially scan source blocks via TID Range Scan to verify existence and full-column equality.
        await self._verify_source_blocks(conn, t)

    async def _drain_deltas(self, conn: Any, *, max_batches: int = 100) -> None:
        for _ in range(max_batches):
            async with conn.transaction(isolation='repeatable_read'):
                n = await self.consume(conn)
            if n < BATCH_SIZE:
                break

    async def copy_and_verify(self, conn: Any) -> None:
        for t in self.tables.values():
            await self._copy_table(conn, t)
        # Dedicated worker connection owns all target writes and index construction.
        await conn.execute("SET statement_timeout='15min'")
        try:
            for t in self.tables.values():
                await sync_table_constraints_and_indexes(
                    conn, self.schema, t.name, self.prefix, concurrently=False
                )
            await ensure_shard_vector_index(conn, self.schema, self.prefix, concurrently=False)
        finally:
            await conn.execute('RESET statement_timeout')
        self.progress['index_ready'] = await shard_tables_and_vector_index_ready(conn, self.schema, self.prefix)
        if not self.progress['index_ready']:
            raise RuntimeError('Shard index readiness failed')
        for t in self.tables.values():
            await conn.execute(f'ANALYZE (SKIP_LOCKED) {t.relation(True)}')
        await self.save(conn, 'catching_up')
        await self._drain_deltas(conn)
        for t in self.tables.values():
            await self._verify_table(conn, t)
        await self._drain_deltas(conn)

    async def cutover(self, conn: Any) -> None:
        for _ in range(3):
            try:
                async with session_lock(conn,FENCE,_advisory_key(self.schema,self.bank),budget=CUTOVER_BUDGET):
                    async with asyncio.timeout(CUTOVER_BUDGET):
                        async with conn.transaction():
                            await conn.execute("SET LOCAL statement_timeout='4500ms'")
                            # Pin schema definitions through publication without blocking
                            # ordinary source writes. Concurrent ALTER causes a bounded retry.
                            relations = [t.relation() for t in self.tables.values()]+[t.relation(True) for t in self.tables.values()]
                            await conn.execute('LOCK TABLE '+','.join(relations)+' IN ACCESS SHARE MODE NOWAIT')
                            row = await self.state(conn)
                            if row['backend'] not in {'shared', 'pooled'} or row['attempt_id']!=self.attempt or row['policy']=='pinned_shared':
                                raise RuntimeError('Cutover route/policy/attempt changed')
                            if not self.progress.get('index_ready') or any(self.progress.get('verify',{}).get(n)!='done' for n in self.tables):
                                raise RuntimeError('Cutover requires complete equality certificate')
                            if self.progress.get('schema_signature') != await self.schema_signature(conn) or self.progress['schema_signature'] != await self.schema_signature(conn,target=True):
                                raise RuntimeError('Schema changed during promotion; retry after migration completes')
                            if not await shard_tables_and_vector_index_ready(conn,self.schema,self.prefix):
                                raise RuntimeError('Shard index readiness changed during promotion')
                            await self.save(conn,'cutting_over')
                            await self.consume(conn,final=True)
                            if await conn.fetchval(f'SELECT EXISTS(SELECT 1 FROM {LEDGER} WHERE tenant_schema=$1 AND bank_id=$2 AND attempt_id=$3)',self.schema,self.bank,self.attempt):
                                raise TimeoutError('Cutover pending set is not empty')
                            await conn.execute(f'''UPDATE {ROUTES_TABLE} SET backend='sharded',table_prefix=promotion_prefix,
                                migration_state='cleaning_up',capture_ready=false,shard_schema_version=$4,
                                progress=$5::jsonb,retry_after=NULL,last_error=NULL,updated_at=clock_timestamp() WHERE tenant_schema=$1 AND bank_id=$2 AND attempt_id=$3''',
                                self.schema,self.bank,self.attempt,
                                await self.store._route_store._resolve_initial_shard_version(conn,self.schema),
                                json.dumps({**self.progress,'cutover_deferred':False,'published_at':time.time()}))
                    self.store._invalidate_bank_route_state(self.schema,self.bank)
                    return
            except (TimeoutError,asyncpg.QueryCanceledError,asyncpg.LockNotAvailableError):
                async with conn.transaction(isolation='repeatable_read'):
                    await self.consume(conn)
                await self.save(conn,'catching_up')
        raise CutoverDeferred('Bounded cutover retries exhausted; shared route remains authoritative')

    async def defer(self, conn: Any) -> dict:
        self.progress['cutover_deferred'] = True
        async with conn.transaction():
            await self.save(conn,'catching_up')
            await conn.execute(f"""UPDATE {ROUTES_TABLE} SET retry_after=clock_timestamp()+interval '60 seconds',
                last_error='Cutover budget yielded; capture and equality certificate remain active'
                WHERE tenant_schema=$1 AND bank_id=$2 AND attempt_id=$3""",self.schema,self.bank,self.attempt)
        return {'bank_id':self.bank,'backend':'pooled' if self.source_prefix else 'shared','migration_state':'catching_up','deferred':True}

    async def detach(self, conn: Any) -> None:
        async with session_lock(conn, ADMISSION, _advisory_key(self.schema, f'trigger_registry:{self._source_prefix_key()}')):
            active_banks = await self._active_promotion_banks(conn)
            if active_banks:
                for t in self.tables.values():
                    await self._install_trigger_function(conn, t, active_banks)
                return
            for t in self.tables.values():
                await self.ddl(
                    conn,
                    f'DROP TRIGGER IF EXISTS omh_promotion_capture ON {t.relation()}',
                    relation=t.relation(),
                )
                function = self._capture_function(t.name)
                await conn.execute(f'DROP FUNCTION IF EXISTS {function}()')

    async def abort(self, conn: Any, error: str, *, backoff: int = FAILURE_BACKOFF) -> None:
        self.tables = await catalog(conn, self.schema, self.prefix, source_prefix=self.source_prefix)
        async with session_lock(conn, FENCE, _advisory_key(self.schema, self.bank)):
            await conn.execute(
                f'''UPDATE {ROUTES_TABLE} SET migration_state='failed',capture_ready=false,
                    last_error=$3,retry_after=clock_timestamp()+$4*interval '1 second',updated_at=clock_timestamp()
                    WHERE tenant_schema=$1 AND bank_id=$2 AND backend IN ('shared','pooled') ''',
                self.schema,
                self.bank,
                error,
                backoff,
            )
        await self.detach(conn)
        await conn.execute(f'DELETE FROM {LEDGER} WHERE tenant_schema=$1 AND bank_id=$2 AND attempt_id=$3',self.schema,self.bank,self.attempt)
        if self.prefix and self.prefix != self.source_prefix:
            await drop_bank_tables(conn,self.schema,self.prefix)
        await conn.execute(f'''UPDATE {ROUTES_TABLE} SET promotion_prefix=NULL,promotion_source_prefix=NULL,
            attempt_id=NULL,progress='{{}}'
            WHERE tenant_schema=$1 AND bank_id=$2 AND backend IN ('shared','pooled') ''',self.schema,self.bank)

    async def _delete_ctids(self, conn: Any, t: Table, ctids: list[Any], batch: int) -> int:
        idx = 0
        min_failures = 0
        while idx < len(ctids):
            chunk = ctids[idx : idx + batch]
            started = time.monotonic()
            try:
                async with conn.transaction():
                    await conn.execute("SET LOCAL lock_timeout='50ms'")
                    await conn.execute("SET LOCAL statement_timeout='5s'")
                    await conn.execute(
                        f'DELETE FROM {t.relation()} s WHERE s.ctid = ANY($1::tid[]) AND {t.predicate("s", "$2")}',
                        chunk,
                        self.bank,
                    )
            except (asyncpg.QueryCanceledError, asyncpg.LockNotAvailableError):
                if batch <= CLEANUP_BATCH_MIN:
                    min_failures += 1
                    if min_failures >= CLEANUP_MIN_BATCH_RETRIES:
                        raise
                else:
                    batch = max(batch // 2, CLEANUP_BATCH_MIN)
                    min_failures = 0
                await asyncio.sleep(0.05 + secrets.randbelow(100) / 1000)
                continue
            min_failures = 0
            idx += len(chunk)
            if time.monotonic() - started < CLEANUP_FAST_THRESHOLD:
                batch = min(batch + CLEANUP_BATCH_STEP, BATCH_SIZE)
            await asyncio.sleep(0.01)
        return batch

    async def _cleanup_table(self, conn: Any, t: Table) -> None:
        state = self.progress.get('cleanup', {}).get(t.name)
        if state is True:
            return
        if not await conn.fetchval(f'SELECT EXISTS(SELECT 1 FROM {t.relation()} s WHERE {t.predicate()})', self.bank):
            self.progress.setdefault('cleanup', {})[t.name] = True
            await self.save(conn)
            return
        relfilenode = await self._table_relfilenode(conn, t)
        block = self._ctid_scan_start(state, relfilenode, t.name, 'cleanup')
        batch = CLEANUP_BATCH_INITIAL
        while True:
            total_blocks = await self._table_blocks(conn, t)
            while block < total_blocks:
                end_block = min(block + COPY_BLOCK_RANGE, total_blocks)
                rows = await conn.fetch(
                    f'''SELECT s.ctid FROM {t.relation()} s
                        WHERE {t.predicate()}
                          AND s.ctid >= ('(' || $2::bigint || ',1)')::tid
                          AND s.ctid < ('(' || $3::bigint || ',1)')::tid''',
                    self.bank,
                    block,
                    end_block,
                )
                if rows:
                    batch = await self._delete_ctids(conn, t, [r['ctid'] for r in rows], batch)
                block = end_block
                self.progress.setdefault('cleanup', {})[t.name] = {'block': block, 'relfilenode': relfilenode}
                await self.save(conn)
            current_node = await self._table_relfilenode(conn, t)
            if current_node != relfilenode:
                logger.warning(
                    'Table %s relfilenode changed (%s -> %s) during cleanup; restarting ctid scan',
                    t.name,
                    relfilenode,
                    current_node,
                )
                relfilenode, block = current_node, 0
                self.progress.setdefault('cleanup', {})[t.name] = {'block': 0, 'relfilenode': relfilenode}
                await self.save(conn)
                continue
            self.progress.setdefault('cleanup', {})[t.name] = True
            await self.save(conn)
            return

    async def cleanup(self, conn: Any) -> None:
        row = await self.state(conn)
        if row is not None and self.source_prefix is None:
            promo_src = row['promotion_source_prefix'] if 'promotion_source_prefix' in row else None
            if promo_src:
                self.source_prefix = promo_src
        self.tables = await catalog(conn,self.schema,self.prefix,source_prefix=self.source_prefix)
        self.progress = decode(row['progress'])
        remaining = STABILITY_GRACE-(time.time()-self.progress.get('published_at',0))
        if remaining>0:
            await asyncio.sleep(remaining)
        await self.detach(conn)
        await conn.execute(f'DELETE FROM {LEDGER} WHERE tenant_schema=$1 AND bank_id=$2 AND attempt_id=$3',self.schema,self.bank,self.attempt)
        # Only the three native names, vector access methods and exact bank/fact
        # predicates qualify. Operator-created partial indexes are left alone.
        from hindsight_api.engine.retain.bank_utils import _BANK_INDEX_FACT_TYPES, _bank_index_name
        internal_id = await conn.fetchval(f'SELECT internal_id FROM {fq_ident(self.schema,"banks")} WHERE bank_id=$1',self.bank)
        names = {_bank_index_name(ft,str(internal_id)):ft for ft in _BANK_INDEX_FACT_TYPES} if internal_id else {}
        src_mu_rel = self.tables['memory_units'].relation()
        indexes = await conn.fetch(
            """SELECT i.relname
               FROM pg_index x
               JOIN pg_class i ON i.oid=x.indexrelid
               JOIN pg_am am ON am.oid=i.relam
               JOIN unnest($2::text[], $3::text[]) AS expected(index_name, fact_type)
                 ON expected.index_name = i.relname
               WHERE x.indrelid=$1::regclass
                 AND x.indpred IS NOT NULL
                 AND am.amname=ANY($4::text[])
                 AND (
                     strpos(pg_get_expr(x.indpred,x.indrelid), '(bank_id = ' || quote_literal($5::text) || '::text)') > 0
                     OR strpos(pg_get_expr(x.indpred,x.indrelid), '(bank_id = ' || CASE
                         WHEN current_setting('standard_conforming_strings') = 'on'
                         THEN '''' || replace($5::text, '''', '''''') || ''''
                         ELSE ltrim(quote_literal($5::text), 'E')
                     END || '::text)') > 0
                 )
                 AND strpos(pg_get_expr(x.indpred,x.indrelid), '(fact_type = ' || quote_literal(expected.fact_type) || '::text)') > 0""",
            src_mu_rel,
            list(names.keys()),
            list(names.values()),
            ['hnsw','diskann','vchordrq','scann','ivfflat'],
            self.bank,
        )
        for idx in indexes:
            await self.ddl(
                conn,
                f'DROP INDEX CONCURRENTLY IF EXISTS {fq_ident(self.schema, idx["relname"])}',
                relation=src_mu_rel,
                transactional=False,
                statement_timeout='5s',
            )
        for t in reversed(list(self.tables.values())):
            await self._cleanup_table(conn, t)
        for t in self.tables.values():
            if await conn.fetchval(f'SELECT EXISTS(SELECT 1 FROM {t.relation()} s WHERE {t.predicate()})',self.bank):
                raise RuntimeError('Cleanup leftovers remain')
            await conn.execute(f'ANALYZE (SKIP_LOCKED) {t.relation()}')
        await conn.execute(f'''UPDATE {ROUTES_TABLE} SET migration_state='idle',promotion_prefix=NULL,
            promotion_source_prefix=NULL,attempt_id=NULL,
            progress='{{}}',retry_after=NULL,last_error=NULL,updated_at=clock_timestamp()
            WHERE tenant_schema=$1 AND bank_id=$2 AND backend='sharded' ''',self.schema,self.bank)
        if self.source_prefix and callable(getattr(self.store, '_try_gc_empty_sealed_pool', None)):
            await self.store._try_gc_empty_sealed_pool(conn, self.schema, self.source_prefix, budget=1.0)

    async def cancel_deleted(self, bank: str, schema: str) -> None:
        self.bank,self.schema = bank,schema
        pool = await self.store._ensure_coord_pool()
        async with pool.acquire(timeout=5) as conn:
            row = await self.state(conn)
            if not row or not row['promotion_prefix']:
                return
            self.load(row)
            self.tables = await catalog(conn,schema,self.prefix,source_prefix=self.source_prefix)
            was_cleaning_up = row['backend'] == 'sharded' and row['migration_state'] == 'cleaning_up'
            await conn.execute(f"UPDATE {ROUTES_TABLE} SET migration_state='failed',capture_ready=false WHERE tenant_schema=$1 AND bank_id=$2",schema,bank)
            await self.detach(conn)
            await conn.execute(f'DELETE FROM {LEDGER} WHERE tenant_schema=$1 AND bank_id=$2',schema,bank)
            if row['backend'] in {'shared', 'pooled'} and self.prefix and self.prefix != self.source_prefix:
                await drop_bank_tables(conn,schema,self.prefix)
            if was_cleaning_up:
                src_mu_rel = self.tables['memory_units'].relation()
                indexes = await conn.fetch(
                    """SELECT i.relname
                       FROM pg_index x
                       JOIN pg_class i ON i.oid=x.indexrelid
                       JOIN pg_am am ON am.oid=i.relam
                       WHERE x.indrelid=$1::regclass
                         AND x.indpred IS NOT NULL
                         AND i.relname LIKE 'idx\\_mu\\_emb\\_%'
                         AND am.amname=ANY($3::text[])
                         AND (
                             strpos(pg_get_expr(x.indpred,x.indrelid), '(bank_id = ' || quote_literal($2::text) || '::text)') > 0
                             OR strpos(pg_get_expr(x.indpred,x.indrelid), '(bank_id = ' || CASE
                                 WHEN current_setting('standard_conforming_strings') = 'on'
                                 THEN '''' || replace($2::text, '''', '''''') || ''''
                                 ELSE ltrim(quote_literal($2::text), 'E')
                             END || '::text)') > 0
                         )""",
                    src_mu_rel,
                    self.bank,
                    ['hnsw','diskann','vchordrq','scann','ivfflat'],
                )
                for idx in indexes:
                    await self.ddl(
                        conn,
                        f'DROP INDEX CONCURRENTLY IF EXISTS {fq_ident(schema, idx["relname"])}',
                        relation=src_mu_rel,
                        transactional=False,
                        statement_timeout='5s',
                    )
                for t in reversed(list(self.tables.values())):
                    await self._cleanup_table(conn, t)
            await conn.execute(f"UPDATE {ROUTES_TABLE} SET promotion_prefix=NULL,promotion_source_prefix=NULL,attempt_id=NULL,migration_state='idle' WHERE tenant_schema=$1 AND bank_id=$2",schema,bank)
            if was_cleaning_up and self.source_prefix and callable(getattr(self.store, '_try_gc_empty_sealed_pool', None)):
                await self.store._try_gc_empty_sealed_pool(conn, schema, self.source_prefix, budget=1.0)


def quote_literal(value: str) -> str:
    return "'"+value.replace("'","''")+"'"


class PromotionWorker:
    def __init__(self, store: Any):
        self.store = store
        self.cursors: dict[str,str] = {}
        self._below_threshold_until: OrderedDict[tuple[str, str], float] = OrderedDict()

    @staticmethod
    @asynccontextmanager
    async def _acquire_conn(conn_or_pool: Any) -> AsyncIterator[Any]:
        if hasattr(conn_or_pool, 'acquire'):
            async with conn_or_pool.acquire(timeout=5) as conn:
                yield conn
        else:
            yield conn_or_pool

    async def _query_pending_work(self, conn: Any) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
        rows = await conn.fetch(
            f'''SELECT tenant_schema,bank_id FROM {ROUTES_TABLE}
                WHERE migration_state<>'idle' AND (retry_after IS NULL OR retry_after<=clock_timestamp())
                ORDER BY updated_at LIMIT 32'''
        )
        recoveries: list[tuple[str, str]] = []
        if rows:
            # Skip promotions whose OWNER advisory lock is currently held by a live backend
            # so other replicas do not stall 5s on OWNER timeouts while a promotion runs.
            held_owner_rows = await conn.fetch(
                "SELECT objid::bigint AS objid FROM pg_locks "
                "WHERE locktype = 'advisory' AND classid = $1::oid AND granted",
                OWNER & 0xFFFFFFFF,
            )
            held_owners = {int(r['objid']) for r in held_owner_rows}
            for r in rows:
                schema, bank_id = str(r['tenant_schema']), str(r['bank_id'])
                if (_advisory_key(schema, bank_id) & 0xFFFFFFFF) not in held_owners:
                    recoveries.append((schema, bank_id))
        gc_buckets: list[tuple[str, str]] = []
        if callable(getattr(self.store, '_try_gc_empty_sealed_pool', None)):
            if await conn.fetchval('SELECT to_regclass($1) IS NOT NULL', BUCKETS_TABLE):
                buckets = await conn.fetch(
                    f'''SELECT tenant_schema, table_prefix FROM {BUCKETS_TABLE}
                        WHERE table_prefix <> '' AND state IN ('sealed', 'dropping')
                        ORDER BY tenant_schema, table_prefix'''
                )
                gc_buckets = [(str(b['tenant_schema']), str(b['table_prefix'])) for b in buckets]
        return recoveries, gc_buckets

    async def _gc_sealed_buckets(
        self,
        gc_buckets: list[tuple[str, str]],
        conn_or_pool: Any,
    ) -> bool:
        if not gc_buckets or not callable(getattr(self.store, '_try_gc_empty_sealed_pool', None)):
            return True
        for schema, prefix in gc_buckets:
            if self.store._promotion_stopping:
                return False
            try:
                async with self._acquire_conn(conn_or_pool) as conn:
                    await self.store._try_gc_empty_sealed_pool(conn, schema, prefix, budget=1.0)
            except Exception as exc:
                logger.warning(
                    'Sealed pool GC sweep deferred for %s.%s: %s',
                    schema,
                    prefix,
                    exc,
                )
        return True

    async def _recover_pending(self, conn_or_pool: Any) -> bool:
        async with self._acquire_conn(conn_or_pool) as conn:
            recoveries, gc_buckets = await self._query_pending_work(conn)
        for schema, bank_id in recoveries:
            if self.store._promotion_stopping:
                return False
            try:
                await Promotion(self.store).run(bank_id, schema)
            except Exception as exc:
                logger.warning('Promotion recovery deferred: %s', exc)
        return await self._gc_sealed_buckets(gc_buckets, conn_or_pool)

    async def _discover_schemas(self) -> list[str]:
        engine = self.store._resolve_engine()
        schemas = {get_config().database_schema or DEFAULT_DATABASE_SCHEMA}
        tenant = getattr(engine, '_tenant_extension', None)
        if tenant:
            schemas.update(t.schema for t in await tenant.list_tenants() if t.schema)
        return sorted(schemas)

    async def _prefilter_active_schemas(self, conn: Any, schemas: list[str], config: Any) -> list[str]:
        """Filter tenant schemas via lock-free O(1) catalog/stats & route metadata before probing banks/memory_units."""
        if not schemas:
            return []
        if config.mode == 'auto' and config.promote_min_rows > 0:
            # Tiny thresholds (e.g. tests with promote_min_rows=1) have no safe stats-lag margin
            # against PostgreSQL's async pgstat flush window, so scan candidate schemas directly.
            if config.promote_min_rows <= 64:
                return list(schemas)
            row_floor = max(1, config.promote_min_rows // 2)
            # Lock-free pg_class.relpages floor (accounting for TOASTed embeddings) handles
            # pg_stat_reset() without acquiring AccessShareLock on every cold tenant table.
            byte_floor = config.promote_min_rows * COLD_SCHEMA_MIN_BYTES_PER_ROW
            rows = await conn.fetch(
                f'''SELECT DISTINCT tenant_schema
                    FROM (
                        SELECT n.nspname AS tenant_schema
                        FROM pg_class c
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE n.nspname = ANY($1::text[])
                          AND c.relkind IN ('r', 'p')
                          AND (c.relname = 'memory_units' OR c.relname ~ '^pool_[0-9]+_memory_units$')
                          AND (
                              GREATEST(pg_stat_get_live_tuples(c.oid), c.reltuples::bigint, 0) >= $2
                              OR GREATEST(pg_stat_get_tuples_inserted(c.oid) - pg_stat_get_tuples_deleted(c.oid), 0) >= $2
                              OR c.relpages::bigint * current_setting('block_size')::bigint >= $3
                          )
                        UNION
                        SELECT DISTINCT tenant_schema
                        FROM {ROUTES_TABLE}
                        WHERE tenant_schema = ANY($1::text[])
                          AND (policy = 'pinned_sharded' OR migration_state <> 'idle')
                    ) active
                    ORDER BY tenant_schema''',
                schemas,
                row_floor,
                byte_floor,
            )
        else:
            rows = await conn.fetch(
                f'''SELECT DISTINCT tenant_schema
                    FROM {ROUTES_TABLE}
                    WHERE tenant_schema = ANY($1::text[])
                      AND (policy = 'pinned_sharded' OR migration_state <> 'idle')
                    ORDER BY tenant_schema''',
                schemas,
            )
        return [str(r['tenant_schema']) for r in rows]

    def _record_below_threshold(self, key: tuple[str, str], now_mono: float) -> None:
        self._below_threshold_until[key] = now_mono + AUTO_SAMPLE_INTERVAL
        self._below_threshold_until.move_to_end(key)
        while len(self._below_threshold_until) > BELOW_THRESHOLD_CACHE_MAX:
            self._below_threshold_until.popitem(last=False)

    async def _evaluate_candidate(self, conn: Any, schema: str, bank: str, config: Any) -> bool:
        now_mono = time.monotonic()
        # Read-only fast-path check before writing bank_storage_routes so tiny banks never
        # create or churn route rows solely to stamp sampled_at.
        row = await conn.fetchrow(
            f'''SELECT backend, table_prefix, policy, migration_state, retry_after,
                       threshold_samples, sampled_at, clock_timestamp() AS sampled_now
                FROM {ROUTES_TABLE}
                WHERE tenant_schema=$1 AND bank_id=$2''',
            schema,
            bank,
        )
        if row is not None:
            if row['backend'] not in {'shared', 'pooled'} or row['policy'] == 'pinned_shared' or row['migration_state'] != 'idle':
                return False
            if row['retry_after'] and row['retry_after'] > row['sampled_now']:
                return False
            if row['policy'] == 'pinned_sharded':
                return True
        if config.mode != 'auto' or config.promote_min_rows == 0:
            return False
        if self._below_threshold_until.get((schema, bank), 0.0) > now_mono:
            return False
        if row is not None and row['sampled_at'] and (row['sampled_now'] - row['sampled_at']).total_seconds() < AUTO_SAMPLE_INTERVAL:
            return False

        mu_name = f"{row['table_prefix']}_memory_units" if row and row['backend'] == 'pooled' and row['table_prefix'] else 'memory_units'
        n = await conn.fetchval(
            f'SELECT count(*) FROM (SELECT 1 FROM {fq_ident(schema, mu_name)} WHERE bank_id=$1 LIMIT $2) s',
            bank,
            config.promote_min_rows,
        )
        if n < config.promote_min_rows and (row is None or int(row['threshold_samples'] or 0) == 0):
            self._record_below_threshold((schema, bank), now_mono)
            return False

        async with conn.transaction():
            await conn.execute(
                f"INSERT INTO {ROUTES_TABLE}(tenant_schema,bank_id,backend) VALUES($1,$2,'shared') ON CONFLICT DO NOTHING",
                schema,
                bank,
            )
            locked = await conn.fetchrow(
                f'''SELECT *,clock_timestamp() AS sampled_now FROM {ROUTES_TABLE}
                    WHERE tenant_schema=$1 AND bank_id=$2 FOR UPDATE''',
                schema,
                bank,
            )
            if locked['backend'] not in {'shared', 'pooled'} or locked['policy'] == 'pinned_shared' or locked['migration_state'] != 'idle':
                return False
            if locked['retry_after'] and locked['retry_after'] > locked['sampled_now']:
                return False
            if locked['policy'] == 'pinned_sharded':
                return True
            if locked['sampled_at'] and (locked['sampled_now'] - locked['sampled_at']).total_seconds() < AUTO_SAMPLE_INTERVAL:
                return False
            locked_mu = f"{locked['table_prefix']}_memory_units" if locked['backend'] == 'pooled' and locked['table_prefix'] else 'memory_units'
            if locked_mu != mu_name:
                n = await conn.fetchval(
                    f'SELECT count(*) FROM (SELECT 1 FROM {fq_ident(schema, locked_mu)} WHERE bank_id=$1 LIMIT $2) s',
                    bank,
                    config.promote_min_rows,
                )
            samples = locked['threshold_samples'] + 1 if n >= config.promote_min_rows else 0
            await conn.execute(
                f'UPDATE {ROUTES_TABLE} SET threshold_samples=$3,sampled_at=clock_timestamp() WHERE tenant_schema=$1 AND bank_id=$2',
                schema,
                bank,
                samples,
            )
            self._below_threshold_until.pop((schema, bank), None)
            return samples >= 2

    @staticmethod
    def _should_evaluate_candidate(row: Any, *, auto_enabled: bool) -> bool:
        if row['backend'] and row['backend'] not in {'shared', 'pooled'}:
            return False
        if row['policy'] == 'pinned_shared' or (row['migration_state'] and row['migration_state'] != 'idle'):
            return False
        if row['retry_after'] and row['retry_after'] > row['now_ts']:
            return False
        if row['policy'] == 'pinned_sharded':
            return True
        if not auto_enabled:
            return False
        return not (
            row['sampled_at']
            and (row['now_ts'] - row['sampled_at']).total_seconds() < AUTO_SAMPLE_INTERVAL
        )

    async def _collect_due_banks(self, conn_or_pool: Any, schema: str, config: Any) -> list[str]:
        due: list[str] = []
        now_mono = time.monotonic()
        async with self._acquire_conn(conn_or_pool) as conn:
            if not await conn.fetchval('SELECT to_regclass($1) IS NOT NULL', fq_ident(schema, 'banks')):
                return due
            auto_enabled = config.mode == 'auto' and config.promote_min_rows > 0
            candidates = await conn.fetch(
                f'''SELECT b.bank_id, r.policy, r.backend, r.migration_state,
                           r.retry_after, r.sampled_at, clock_timestamp() AS now_ts
                    FROM {fq_ident(schema, 'banks')} b
                    LEFT JOIN {ROUTES_TABLE} r
                      ON r.tenant_schema = $1 AND r.bank_id = b.bank_id
                    WHERE b.bank_id > $2
                    ORDER BY b.bank_id LIMIT 100''',
                schema,
                self.cursors.get(schema, ''),
            )
            self.cursors[schema] = candidates[-1]['bank_id'] if candidates else ''
            for b in candidates:
                if not self._should_evaluate_candidate(b, auto_enabled=auto_enabled):
                    continue
                if b['policy'] != 'pinned_sharded' and self._below_threshold_until.get((schema, b['bank_id']), 0.0) > now_mono:
                    continue
                if await self._evaluate_candidate(conn, schema, b['bank_id'], config):
                    due.append(b['bank_id'])
        return due

    async def _scan_under_scanner_lock(
        self, dsn: str
    ) -> tuple[list[tuple[str, str]], list[tuple[str, str]]] | None:
        # Hold cluster SCANNER(0) on a short-lived dedicated connection strictly for fast
        # discovery/sampling, then release and close before running long Promotion jobs so
        # multi-replica max_concurrent_migrations > 1 and crash recovery are never blocked.
        recoveries: list[tuple[str, str]] = []
        due_promotions: list[tuple[str, str]] = []
        scanner_conn = await asyncpg.connect(dsn, statement_cache_size=0, timeout=5)
        acquired = False
        try:
            acquired = bool(await scanner_conn.fetchval('SELECT pg_try_advisory_lock($1,$2)', SCANNER, 0))
            if not acquired:
                return None
            recoveries, gc_buckets = await self._query_pending_work(scanner_conn)
            # Run fast empty-pool GC on scanner_conn (respecting SCANNER -> BUCKET lock order)
            # so _coord_pool is never created or polluted with sealed-pool relcache entries.
            if not await self._gc_sealed_buckets(gc_buckets, scanner_conn):
                return None
            config = self.store._sharding_config
            # Explicit intent and recovery run in all modes; threshold admissions only in auto.
            all_schemas = await self._discover_schemas()
            active_schemas = await self._prefilter_active_schemas(scanner_conn, all_schemas, config)
            for schema in active_schemas:
                if self.store._promotion_stopping:
                    return None
                for bank in await self._collect_due_banks(scanner_conn, schema, config):
                    due_promotions.append((schema, bank))
            return recoveries, due_promotions
        finally:
            if acquired and not scanner_conn.is_closed():
                try:
                    await scanner_conn.fetchval('SELECT pg_advisory_unlock($1,$2)', SCANNER, 0)
                except Exception:
                    pass
            if not scanner_conn.is_closed():
                await scanner_conn.close()

    async def tick(self) -> None:
        backend = self.store._ready_core_backend()
        if backend is None:
            return
        async with backend.acquire() as conn:
            if not await conn.fetchval('SELECT to_regclass($1) IS NOT NULL', LEDGER):
                return  # metadata migration is owned by the normal startup bridge
        dsn = await Promotion(self.store).validate()
        work = await self._scan_under_scanner_lock(dsn)
        if work is None:
            return
        recoveries, due_promotions = work
        for schema, bank_id in recoveries:
            if self.store._promotion_stopping:
                return
            try:
                await Promotion(self.store).run(bank_id, schema)
            except Exception as exc:
                logger.warning('Promotion recovery deferred: %s', exc)
        for schema, bank in due_promotions:
            if self.store._promotion_stopping:
                return
            try:
                await Promotion(self.store).run(bank, schema, automatic=True)
            except Exception as exc:
                logger.warning('Automatic promotion deferred for %s/%s: %s', schema, bank, exc)

    async def run(self) -> None:
        while not self.store._promotion_stopping:
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.debug('Promotion worker waiting for backend/migrations: %s',exc)
            await asyncio.sleep(WORKER_TICK_INTERVAL)
