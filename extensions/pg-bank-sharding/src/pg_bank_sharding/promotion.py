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
from collections import defaultdict
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from typing import Any

import asyncpg
from hindsight_api.config import DEFAULT_DATABASE_SCHEMA, get_config
from hindsight_api.pg0 import resolve_database_url

from pg_bank_sharding.coordination import ADMISSION, FENCE, OWNER, SLOTS, database_identity, session_lock
from pg_bank_sharding.ddl import (SHARD_TABLE_ORDER, _advisory_key, _fetch_table_constraints,
    drop_bank_tables, ensure_shard_vector_index, provision_bank_tables, shard_tables_and_vector_index_ready, safe_prefixed_ident)
from pg_bank_sharding.router import BankRoute, ROUTES_TABLE, fq_ident, quote_ident

logger = logging.getLogger(__name__)
LEDGER = '_omh_pg_bank_sharding.promotion_deltas'
BATCH_SIZE = 5000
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
STABILITY_GRACE = 1.0
DDL_RETRIES = 40
DDL_BUDGET = 5.0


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
        return fq_ident(self.schema, f'{self.prefix}_{self.name}' if target else self.name)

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
            return f'EXISTS (SELECT 1 FROM {fq_ident(self.schema,"memory_units")} owner_bank WHERE owner_bank.id={alias}.unit_id AND owner_bank.bank_id={bank})'
        return f'EXISTS (SELECT 1 FROM {fq_ident(self.schema,"entities")} owner_bank WHERE owner_bank.id={alias}.entity_id_1 AND owner_bank.bank_id={bank})'


async def catalog(conn: Any, schema: str, prefix: str) -> dict[str, Table]:
    out = {}
    for name in SHARD_TABLE_ORDER:
        attrs = await conn.fetch('''SELECT a.attname, a.attnotnull, a.attgenerated::text AS generated, a.attidentity::text AS identity
            FROM pg_attribute a WHERE a.attrelid=$1::regclass AND a.attnum>0 AND NOT a.attisdropped
            ORDER BY a.attnum''', fq_ident(schema, name))
        constraints = await _fetch_table_constraints(conn, schema, name)
        pk = next((list(c['local_cols']) for c in constraints if c['contype']=='p'), None)
        index_keys = list(pk or [])
        if not pk:
            index = await conn.fetchrow("""SELECT i.indexrelid,
                ARRAY(SELECT pg_get_indexdef(i.indexrelid,k,true) FROM generate_series(1,i.indnkeyatts) k) AS expressions,
                ARRAY(SELECT DISTINCT a.attname FROM pg_depend d JOIN pg_attribute a
                  ON a.attrelid=d.refobjid AND a.attnum=d.refobjsubid
                  WHERE d.objid=i.indexrelid AND d.refobjid=i.indrelid AND d.refobjsubid>0 ORDER BY a.attname) AS columns
                FROM pg_index i WHERE i.indrelid=$1::regclass AND i.indisunique AND i.indisvalid
                  AND i.indpred IS NULL ORDER BY i.indnkeyatts LIMIT 1""",fq_ident(schema,name))
            if index:
                pk,index_keys = list(index['columns']),list(index['expressions'])
        if not pk:
            raise RuntimeError(f'Promotion requires a unique catalog key on {schema}.{name}')
        cols = [a['attname'] for a in attrs if not a['generated'] and a['attname'] != 'embedding_next']
        fks = [c for c in constraints if c['contype']=='f' and c['ref_schema']==schema and c['ref_table'] in SHARD_TABLE_ORDER]
        out[name] = Table(name, schema, prefix, pk, cols, fks, 'bank_id' in cols,index_keys,[a['attname'] for a in attrs if a['identity']],
                          [a['attname'] for a in attrs if a['attname'] in pk and not a['attnotnull']])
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
        self.progress: dict = {}

    async def validate(self) -> str:
        if self.config.route_cache_ttl_seconds != 0:
            raise ValueError('Online promotion requires route cache TTL 0')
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
        tables = await catalog(conn, schema, '')
        counts, sizes, estimates = {}, {}, {}
        for name, t in tables.items():
            counts[name] = await conn.fetchval(f'SELECT count(*) FROM {t.relation()} s WHERE {t.predicate()}', bank)
            sizes[name] = await conn.fetchval('SELECT pg_total_relation_size($1::regclass)', t.relation())
            total = await conn.fetchval('SELECT reltuples FROM pg_class WHERE oid=$1::regclass',t.relation())
            estimates[name] = int(sizes[name]*counts[name]/max(float(total),counts[name],1))
        return {'bank_id': bank, 'schema': schema, 'rows': counts, 'shared_relation_bytes': sizes,'estimated_bank_bytes':estimates}

    async def schema_signature(self, conn: Any, *, target: bool = False) -> list:
        rows = await conn.fetch("""SELECT c.relname,a.attname,a.atttypid,a.atttypmod,
            a.attnotnull,a.attgenerated::text,a.attidentity::text,
            CASE WHEN a.attidentity='' THEN pg_get_expr(d.adbin,d.adrelid) END AS expression
            FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
            LEFT JOIN pg_attrdef d ON d.adrelid=c.oid AND d.adnum=a.attnum
            WHERE n.nspname=$1 AND c.relname=ANY($2::text[]) AND a.attname<>'embedding_next'
            ORDER BY c.relname,a.attnum""",self.schema,
            [f'{self.prefix}_{n}' if target else n for n in SHARD_TABLE_ORDER])
        columns = [[r['relname'].removeprefix(self.prefix+'_') if target else r['relname'],*list(r)[1:]] for r in rows]
        semantics = []
        for name in SHARD_TABLE_ORDER:
            relation = fq_ident(self.schema, f'{self.prefix}_{name}' if target else name)
            constraints = await conn.fetch("""SELECT c.contype::text, pg_get_constraintdef(c.oid,true) AS definition,
                c.convalidated, rn.nspname AS ref_schema, rc.relname AS ref_table
                FROM pg_constraint c LEFT JOIN pg_class rc ON rc.oid=c.confrelid
                LEFT JOIN pg_namespace rn ON rn.oid=rc.relnamespace WHERE c.conrelid=$1::regclass
                AND c.contype IN ('p','u','c','f')""", relation)
            definitions = []
            for c in constraints:
                definition = c['definition']
                if c['contype']=='f':
                    ref = c['ref_table'].removeprefix(self.prefix+'_') if target else c['ref_table']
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
        if await conn.fetchval('''SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid=$1::regclass
            AND tgname='hindsight_reembed' AND NOT tgisinternal)''', fq_ident(self.schema,'memory_units')):
            raise ValueError('Finish reembedding before online promotion')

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
        self.tables = await catalog(conn, self.schema, self.prefix)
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
            if current['backend'] == 'shared' and not isinstance(exc, asyncio.CancelledError):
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
            return {'bank_id': self.bank, 'backend': 'shared', 'migration_state': 'failed'}
        if row and row['policy'] == 'pinned_shared':
            raise ValueError('Bank is pinned_shared; change policy explicitly before promoting')
        return None

    async def _admit_promotion(self, conn: Any, *, automatic: bool) -> None:
        async with session_lock(conn, ADMISSION, 0):
            async with conn.transaction():
                capacity = await conn.fetchval(
                    f"SELECT count(*) FROM {ROUTES_TABLE} WHERE backend='sharded' OR promotion_prefix IS NOT NULL"
                )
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
                reserved = await conn.execute(
                    f'''UPDATE {ROUTES_TABLE} SET migration_state='preparing',promotion_prefix=$3,
                        attempt_id=$4,capture_ready=false,progress='{{}}',last_error=NULL,retry_after=NULL,
                        updated_at=clock_timestamp() WHERE tenant_schema=$1 AND bank_id=$2 AND backend='shared' AND policy<>'pinned_shared' ''',
                    self.schema,
                    self.bank,
                    self.prefix,
                    self.attempt,
                )
                if reserved != 'UPDATE 1':
                    raise ValueError('Bank route or pinned policy changed before admission')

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
            if row and row['backend'] == 'shared':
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
                self.prefix, self.attempt = 'bank_' + secrets.token_hex(4), secrets.token_hex(16)
                self.tables = await catalog(conn, schema, self.prefix)
                await self.preflight(conn)
                await self._admit_promotion(conn, automatic=automatic)
                self.tables = await catalog(conn, schema, self.prefix)
                return await self._execute_promotion(conn)
        finally:
            await conn.close()

    def load(self, row: Any) -> None:
        self.prefix = row['promotion_prefix'] or row['table_prefix'] or ''
        self.attempt = row['attempt_id'] or ''
        self.progress = decode(row['progress'])

    async def ddl(self, conn: Any, sql: str) -> None:
        deadline = time.monotonic() + DDL_BUDGET
        for attempt in range(DDL_RETRIES):
            try:
                async with conn.transaction():
                    await conn.execute("SET LOCAL lock_timeout='50ms'")
                    await conn.execute("SET LOCAL statement_timeout='500ms'")
                    await conn.execute(sql)
                return
            except (asyncpg.LockNotAvailableError, asyncpg.QueryCanceledError):
                remaining = deadline - time.monotonic()
                if attempt == DDL_RETRIES - 1 or remaining <= 0:
                    raise
                delay = min(0.025 * (1.5 ** attempt), 0.15) + secrets.randbelow(50) / 1000
                await asyncio.sleep(min(delay, remaining))

    async def _active_promotion_banks(self, conn: Any) -> list[str]:
        rows = await conn.fetch(
            f'''SELECT bank_id FROM {ROUTES_TABLE}
                WHERE tenant_schema=$1 AND backend='shared'
                  AND migration_state IN ('preparing','backfilling','catching_up','cutting_over')
                ORDER BY bank_id''',
            self.schema,
        )
        return [r['bank_id'] for r in rows]

    async def _install_trigger_function(self, conn: Any, t: Table, active_banks: list[str]) -> str:
        function = fq_ident('_omh_pg_bank_sharding', safe_prefixed_ident('capture', self.schema + '_' + t.name))
        declare = 'DECLARE v_bank_id text; ' if not t.direct and active_banks else ''
        await conn.execute(
            f'CREATE OR REPLACE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql '
            f'AS $capture$ {declare}BEGIN {self.trigger_body(t, active_banks)} END $capture$'
        )
        return function

    def emit(self, table: Table, alias: str, bank_expr: str, op: str) -> str:
        return f'''INSERT INTO {LEDGER}(tenant_schema,bank_id,attempt_id,table_name,op,row_pk)
            SELECT TG_TABLE_SCHEMA,r.bank_id,r.attempt_id,'{table.name}','{op}',{table.key(alias)}
            FROM {ROUTES_TABLE} r WHERE r.tenant_schema=TG_TABLE_SCHEMA AND r.bank_id={bank_expr}
              AND r.backend='shared' AND r.migration_state IN ('preparing','backfilling','catching_up','cutting_over');'''

    def _indirect_emit_lines(self, t: Table, alias: str, active_array: str | None) -> list[str]:
        parent, col = ('memory_units', 'unit_id') if t.name == 'unit_entities' else ('entities', 'entity_id_1')
        op = 'D' if alias == 'OLD' else 'U'
        parent_lookup = f'(SELECT p.bank_id FROM {fq_ident(self.schema, parent)} p WHERE p.id={alias}.{col})'
        cascade_lookup = (
            f"(SELECT d.bank_id FROM {LEDGER} d JOIN {ROUTES_TABLE} r "
            f"ON r.tenant_schema=d.tenant_schema AND r.bank_id=d.bank_id AND r.attempt_id=d.attempt_id "
            f"WHERE d.tenant_schema=TG_TABLE_SCHEMA AND d.table_name='{t.name}' "
            f"AND d.row_pk={t.key(alias)} AND r.backend='shared' LIMIT 1)"
        )
        if not active_array:
            bank_expr = f'COALESCE({parent_lookup},{cascade_lookup})' if alias == 'OLD' else parent_lookup
            return [self.emit(t, alias, bank_expr, op)]
        lines = [f'SELECT p.bank_id INTO v_bank_id FROM {fq_ident(self.schema, parent)} p WHERE p.id={alias}.{col};']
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
                          AND r.bank_id=OLD.bank_id AND r.backend='shared'
                          AND r.migration_state IN ('preparing','backfilling','catching_up','cutting_over') WHERE {predicate};
                          END IF;''')
            lines.append('END IF;')
        return '\n'.join(lines) + "\nIF TG_OP='DELETE' THEN RETURN OLD; END IF; RETURN NEW;"

    async def prepare(self, conn: Any) -> None:
        await provision_bank_tables(conn, BankRoute(self.schema, self.bank, 'sharded', self.prefix), defer_vector_index=True)
        self.progress['schema_signature'] = await self.schema_signature(conn)
        if self.progress['schema_signature'] != await self.schema_signature(conn, target=True):
            raise RuntimeError('Source/shadow schema constraint parity failed')
        async with session_lock(conn, ADMISSION, _advisory_key(self.schema, 'trigger_registry')):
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
        # Native typed tuple ordering; JSON only transports a primary key, never row data.
        order = t.ordering('s')
        cur = t.ordering('c')
        predicate = t.predicate()
        relation = f'(SELECT {pk} FROM {t.relation()} s WHERE {predicate}'
        if union:
            relation += f' UNION SELECT {pk} FROM {t.relation(True)})'
        else:
            relation += ')'
        rows = await conn.fetch(f'''SELECT {t.key()} AS pk FROM {relation} s
            CROSS JOIN jsonb_populate_record(NULL::{t.relation()}, $2::jsonb) c
            WHERE $2::jsonb IS NULL OR ROW({order}) > ROW({cur}) ORDER BY {order} LIMIT $3''',
            self.bank,json.dumps(cursor) if cursor else None,BATCH_SIZE)
        return [decode(r['pk']) for r in rows]

    async def reconcile(self, conn: Any, dirty: dict[str,list]) -> None:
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
                    found = await conn.fetch(f'SELECT DISTINCT {p.key("p")} pk FROM {t.relation()} s JOIN {p.relation()} p ON {join} WHERE {t.match("s","$1")} AND {t.predicate("s","$2")}',arg,self.bank)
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
        for t in self.tables.values():
            if not keys[t.name]:
                continue
            cols = ','.join(quote_ident(c) for c in t.columns)
            arg = '['+','.join(keys[t.name])+']'
            if await conn.fetchval(f'''SELECT EXISTS((SELECT {cols} FROM {t.relation()} s WHERE {t.match('s','$1')} AND {t.predicate('s','$2')}
                EXCEPT SELECT {cols} FROM {t.relation(True)} s WHERE {t.match('s','$1')}) UNION ALL
                (SELECT {cols} FROM {t.relation(True)} s WHERE {t.match('s','$1')}
                EXCEPT SELECT {cols} FROM {t.relation()} s WHERE {t.match('s','$1')} AND {t.predicate('s','$2')}))''',arg,self.bank):
                raise RuntimeError(f'Reconciliation validation failed: {t.name}')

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

    async def copy_and_verify(self, conn: Any) -> None:
        for stage in ('copy','verify'):
            for t in self.tables.values():
                cursor = self.progress.get(stage,{}).get(t.name)
                if cursor=='done':
                    continue
                while True:
                    async with conn.transaction(isolation='repeatable_read'):
                        page = await self.key_page(conn,t,cursor,union=stage=='verify')
                        if page:
                            await self.reconcile(conn,{t.name:page})
                            cursor = page[-1]
                        else:
                            cursor = 'done'
                        self.progress.setdefault(stage,{})[t.name] = cursor
                        await self.save(conn,'backfilling' if stage=='copy' else 'catching_up')
                    if cursor=='done':
                        break
                    await asyncio.sleep(0)
            if stage=='copy':
                # Dedicated worker connection owns all target writes and index construction.
                await conn.execute("SET statement_timeout='15min'")
                try:
                    await ensure_shard_vector_index(conn,self.schema,self.prefix,concurrently=True)
                finally:
                    await conn.execute('RESET statement_timeout')
                self.progress['index_ready'] = await shard_tables_and_vector_index_ready(conn,self.schema,self.prefix)
                if not self.progress['index_ready']:
                    raise RuntimeError('Shard index readiness failed')
                await self.save(conn,'catching_up')
                for _ in range(100):
                    async with conn.transaction(isolation='repeatable_read'):
                        n = await self.consume(conn)
                    if n<BATCH_SIZE:
                        break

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
                            if row['backend']!='shared' or row['attempt_id']!=self.attempt or row['policy']=='pinned_shared':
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
        return {'bank_id':self.bank,'backend':'shared','migration_state':'catching_up','deferred':True}

    async def detach(self, conn: Any) -> None:
        async with session_lock(conn, ADMISSION, _advisory_key(self.schema, 'trigger_registry')):
            active_banks = await self._active_promotion_banks(conn)
            if active_banks:
                for t in self.tables.values():
                    await self._install_trigger_function(conn, t, active_banks)
                return
            for t in self.tables.values():
                await self.ddl(conn, f'DROP TRIGGER IF EXISTS omh_promotion_capture ON {t.relation()}')
                function = fq_ident('_omh_pg_bank_sharding', safe_prefixed_ident('capture', self.schema + '_' + t.name))
                await conn.execute(f'DROP FUNCTION IF EXISTS {function}()')

    async def abort(self, conn: Any, error: str, *, backoff: int = FAILURE_BACKOFF) -> None:
        self.tables = await catalog(conn, self.schema, self.prefix)
        async with session_lock(conn, FENCE, _advisory_key(self.schema, self.bank)):
            await conn.execute(
                f'''UPDATE {ROUTES_TABLE} SET migration_state='failed',capture_ready=false,
                    last_error=$3,retry_after=clock_timestamp()+$4*interval '1 second',updated_at=clock_timestamp()
                    WHERE tenant_schema=$1 AND bank_id=$2 AND backend='shared' ''',
                self.schema,
                self.bank,
                error,
                backoff,
            )
        await self.detach(conn)
        await conn.execute(f'DELETE FROM {LEDGER} WHERE tenant_schema=$1 AND bank_id=$2 AND attempt_id=$3',self.schema,self.bank,self.attempt)
        if self.prefix:
            await drop_bank_tables(conn,self.schema,self.prefix)
        await conn.execute(f'''UPDATE {ROUTES_TABLE} SET promotion_prefix=NULL,attempt_id=NULL,progress='{{}}'
            WHERE tenant_schema=$1 AND bank_id=$2 AND backend='shared' ''',self.schema,self.bank)

    async def _cleanup_table(self, conn: Any, t: Table) -> None:
        if self.progress.get('cleanup', {}).get(t.name):
            return
        batch = CLEANUP_BATCH_INITIAL
        min_failures = 0
        while True:
            started = time.monotonic()
            try:
                async with conn.transaction():
                    await conn.execute("SET LOCAL lock_timeout='50ms'")
                    await conn.execute("SET LOCAL statement_timeout='5s'")
                    status = await conn.execute(
                        f'''DELETE FROM {t.relation()} WHERE ctid IN
                            (SELECT s.ctid FROM {t.relation()} s WHERE {t.predicate()} LIMIT $2)''',
                        self.bank,
                        batch,
                    )
                    self.progress.setdefault('cleanup', {})[t.name] = status == 'DELETE 0'
                    await self.save(conn)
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
            if status == 'DELETE 0':
                break
            if time.monotonic() - started < CLEANUP_FAST_THRESHOLD:
                batch = min(batch + CLEANUP_BATCH_STEP, BATCH_SIZE)
            await asyncio.sleep(0.01)

    async def cleanup(self, conn: Any) -> None:
        self.tables = await catalog(conn,self.schema,self.prefix)
        row = await self.state(conn)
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
        indexes = await conn.fetch("""SELECT i.relname,pg_get_expr(x.indpred,x.indrelid) predicate
            FROM pg_index x JOIN pg_class i ON i.oid=x.indexrelid JOIN pg_am am ON am.oid=i.relam
            WHERE x.indrelid=$1::regclass AND x.indpred IS NOT NULL AND i.relname=ANY($2::text[])
              AND am.amname=ANY($3::text[])""",fq_ident(self.schema,'memory_units'),list(names),
              ['hnsw','diskann','vchordrq','scann','ivfflat'])
        for idx in indexes:
            predicate = idx['predicate'] or ''
            if f"bank_id = {quote_literal(self.bank)}::text" in predicate and f"fact_type = {quote_literal(names[idx['relname']])}::text" in predicate:
                await conn.execute("SET lock_timeout='50ms'")
                await conn.execute("SET statement_timeout='5s'")
                try:
                    await conn.execute(f'DROP INDEX CONCURRENTLY IF EXISTS {fq_ident(self.schema,idx["relname"])}')
                finally:
                    await conn.execute('RESET lock_timeout')
                    await conn.execute('RESET statement_timeout')
        for t in reversed(list(self.tables.values())):
            await self._cleanup_table(conn, t)
        for t in self.tables.values():
            if await conn.fetchval(f'SELECT EXISTS(SELECT 1 FROM {t.relation()} s WHERE {t.predicate()})',self.bank):
                raise RuntimeError('Cleanup leftovers remain')
            await conn.execute(f'ANALYZE (SKIP_LOCKED) {t.relation()}')
        await conn.execute(f'''UPDATE {ROUTES_TABLE} SET migration_state='idle',promotion_prefix=NULL,attempt_id=NULL,
            progress='{{}}',retry_after=NULL,last_error=NULL,updated_at=clock_timestamp()
            WHERE tenant_schema=$1 AND bank_id=$2 AND backend='sharded' ''',self.schema,self.bank)

    async def cancel_deleted(self, bank: str, schema: str) -> None:
        self.bank,self.schema = bank,schema
        pool = await self.store._ensure_coord_pool()
        async with pool.acquire(timeout=5) as conn:
            row = await self.state(conn)
            if not row or not row['promotion_prefix']:
                return
            self.load(row)
            self.tables = await catalog(conn,schema,self.prefix)
            await conn.execute(f"UPDATE {ROUTES_TABLE} SET migration_state='failed',capture_ready=false WHERE tenant_schema=$1 AND bank_id=$2",schema,bank)
            await self.detach(conn)
            await conn.execute(f'DELETE FROM {LEDGER} WHERE tenant_schema=$1 AND bank_id=$2',schema,bank)
            if row['backend']=='shared':
                await drop_bank_tables(conn,schema,self.prefix)
            await conn.execute(f"UPDATE {ROUTES_TABLE} SET promotion_prefix=NULL,attempt_id=NULL,migration_state='idle' WHERE tenant_schema=$1 AND bank_id=$2",schema,bank)


def quote_literal(value: str) -> str:
    return "'"+value.replace("'","''")+"'"


class PromotionWorker:
    def __init__(self, store: Any):
        self.store = store
        self.cursors: dict[str,str] = {}

    async def _recover_pending(self, pool: Any) -> bool:
        async with pool.acquire(timeout=5) as conn:
            rows = await conn.fetch(
                f'''SELECT tenant_schema,bank_id FROM {ROUTES_TABLE}
                    WHERE migration_state<>'idle' AND (retry_after IS NULL OR retry_after<=clock_timestamp())
                    ORDER BY updated_at LIMIT 32'''
            )
        for row in rows:
            if self.store._promotion_stopping:
                return False
            try:
                await Promotion(self.store).run(row['bank_id'], row['tenant_schema'])
            except Exception as exc:
                logger.warning('Promotion recovery deferred: %s', exc)
        return True

    async def _discover_schemas(self) -> list[str]:
        engine = self.store._resolve_engine()
        schemas = {get_config().database_schema or DEFAULT_DATABASE_SCHEMA}
        tenant = getattr(engine, '_tenant_extension', None)
        if tenant:
            schemas.update(t.schema for t in await tenant.list_tenants() if t.schema)
        return sorted(schemas)

    async def _evaluate_candidate(self, conn: Any, schema: str, bank: str, config: Any) -> bool:
        async with conn.transaction():
            await conn.execute(
                f"INSERT INTO {ROUTES_TABLE}(tenant_schema,bank_id,backend) VALUES($1,$2,'shared') ON CONFLICT DO NOTHING",
                schema,
                bank,
            )
            row = await conn.fetchrow(
                f'''SELECT *,clock_timestamp() AS sampled_now FROM {ROUTES_TABLE}
                    WHERE tenant_schema=$1 AND bank_id=$2 FOR UPDATE''',
                schema,
                bank,
            )
            if row['backend'] != 'shared' or row['policy'] == 'pinned_shared' or row['migration_state'] != 'idle':
                return False
            if row['retry_after'] and row['retry_after'] > row['sampled_now']:
                return False
            if row['policy'] == 'pinned_sharded':
                return True
            if config.mode != 'auto' or config.promote_min_rows == 0:
                return False
            if row['sampled_at'] and (row['sampled_now'] - row['sampled_at']).total_seconds() < AUTO_SAMPLE_INTERVAL:
                return False
            n = await conn.fetchval(
                f'SELECT count(*) FROM (SELECT 1 FROM {fq_ident(schema,"memory_units")} WHERE bank_id=$1 LIMIT $2) s',
                bank,
                config.promote_min_rows,
            )
            samples = row['threshold_samples'] + 1 if n >= config.promote_min_rows else 0
            await conn.execute(
                f'UPDATE {ROUTES_TABLE} SET threshold_samples=$3,sampled_at=clock_timestamp() WHERE tenant_schema=$1 AND bank_id=$2',
                schema,
                bank,
                samples,
            )
            return samples >= 2

    @staticmethod
    def _should_evaluate_candidate(row: Any, *, auto_enabled: bool) -> bool:
        if row['backend'] and row['backend'] != 'shared':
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

    async def _collect_due_banks(self, pool: Any, schema: str, config: Any) -> list[str]:
        due: list[str] = []
        async with pool.acquire(timeout=5) as conn:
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
                if await self._evaluate_candidate(conn, schema, b['bank_id'], config):
                    due.append(b['bank_id'])
        return due

    async def tick(self) -> None:
        backend = self.store._ready_core_backend()
        if backend is None:
            return
        async with backend.acquire() as conn:
            if not await conn.fetchval('SELECT to_regclass($1) IS NOT NULL', LEDGER):
                return  # metadata migration is owned by the normal startup bridge
        await Promotion(self.store).validate()
        pool = await self.store._ensure_coord_pool()
        if not await self._recover_pending(pool):
            return
        config = self.store._sharding_config
        # Explicit intent and recovery run in all modes; threshold admissions only in auto.
        for schema in await self._discover_schemas():
            for bank in await self._collect_due_banks(pool, schema, config):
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
