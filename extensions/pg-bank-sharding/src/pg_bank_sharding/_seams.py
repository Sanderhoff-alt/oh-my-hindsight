"""Isolated pre-#7072 runtime seams and fail-fast contract verification for pg-bank-sharding."""

from __future__ import annotations

import functools
import importlib
import inspect
import pkgutil
import sys
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from types import ModuleType
from typing import Any

from hindsight_api.config import DEFAULT_DATABASE_SCHEMA
from hindsight_api.engine import schema as _schema_mod
from hindsight_api.engine.memories import get_memories
from hindsight_api.engine.memories import pg as _pg_pkg
from hindsight_api.engine.memories import postgres as _postgres_mod
from hindsight_api.engine.schema import STORE_TABLES, _is_oracle, get_current_schema
from hindsight_api.engine.search import bm25_term_selection as _bm25_mod
from hindsight_api.engine import vector_index_health as _vih_mod

from pg_bank_sharding.router import fq_ident, quote_ident

_active_shard_prefix: ContextVar[str | None] = ContextVar(
    "omh_pg_bank_sharding_active_prefix",
    default=None,
)
_active_route_ctx: ContextVar[tuple[str, str, str | None] | None] = ContextVar(
    "omh_pg_bank_sharding_active_route_ctx",
    default=None,
)

_REQUIRED_PG_HOLDOUT_MODULES: tuple[str, ...] = (
    "entity_resolver",
    "links",
    "recall",
    "link_expansion",
)

_install_lock = threading.Lock()

_orig_fq_store_table = _schema_mod.fq_store_table
_orig_fq_store_table_explicit = _schema_mod.fq_store_table_explicit
_orig_build_bm25_query_text = _bm25_mod.build_bm25_query_text
_orig_select_selective_bm25_tokens = _bm25_mod.select_selective_bm25_tokens
_orig_plan_bank_vector_indexes = _vih_mod.plan_bank_vector_indexes
_orig_delete_bank: Any = None
_orig_run_consolidation_reconcile: Any = None


def get_active_shard_prefix() -> str | None:
    """Return the active per-bank shard table prefix in the current task context, or None."""
    return _active_shard_prefix.get()


def get_active_route_ctx() -> tuple[str, str, str | None] | None:
    """Return ``(schema, bank_id, prefix)`` for the active routed bank call, or None."""
    return _active_route_ctx.get()


@contextmanager
def shard_prefix_scope(prefix: str | None) -> Iterator[None]:
    """Scope ``STORE_TABLES`` SQL resolution in the current task to ``prefix``."""
    normalized = prefix if prefix else None
    p_tok = _active_shard_prefix.set(normalized)
    r_tok = _active_route_ctx.set(None)
    try:
        yield
    finally:
        _active_route_ctx.reset(r_tok)
        _active_shard_prefix.reset(p_tok)


@contextmanager
def shard_route_scope(schema: str, bank_id: str, prefix: str | None) -> Iterator[None]:
    """Scope ``STORE_TABLES`` SQL resolution to ``(schema, bank_id, prefix)``."""
    normalized = prefix if prefix else None
    p_tok = _active_shard_prefix.set(normalized)
    r_tok = _active_route_ctx.set((schema, bank_id, normalized))
    try:
        yield
    finally:
        _active_route_ctx.reset(r_tok)
        _active_shard_prefix.reset(p_tok)


@functools.wraps(_orig_fq_store_table)
def _sharded_fq_store_table(table_name: str) -> str:
    prefix = _active_shard_prefix.get()
    if prefix and table_name in STORE_TABLES and not _is_oracle():
        schema_name = get_current_schema() or DEFAULT_DATABASE_SCHEMA
        return fq_ident(schema_name, f"{prefix}_{table_name}")
    return _orig_fq_store_table(table_name)


@functools.wraps(_orig_fq_store_table_explicit)
def _sharded_fq_store_table_explicit(table: str, schema: str | None = None) -> str:
    prefix = _active_shard_prefix.get()
    if prefix and table in STORE_TABLES and not _is_oracle():
        if schema:
            return fq_ident(schema, f"{prefix}_{table}")
        return quote_ident(f"{prefix}_{table}")
    return _orig_fq_store_table_explicit(table, schema)


@functools.wraps(_orig_select_selective_bm25_tokens)
async def _sharded_select_selective_bm25_tokens(
    conn: Any,
    tokens: list[str],
    *,
    schema: str,
    table: str,
    language: str,
    max_terms: int,
) -> list[str]:
    prefix = _active_shard_prefix.get()
    if prefix and table == "memory_units":
        table = f"{prefix}_memory_units"
    return await _orig_select_selective_bm25_tokens(
        conn,
        tokens,
        schema=schema,
        table=table,
        language=language,
        max_terms=max_terms,
    )


@functools.wraps(_orig_build_bm25_query_text)
async def _sharded_build_bm25_query_text(
    conn: Any,
    dialect: Any,
    *,
    tokens: list[str],
    query_text: str,
    table: str,
    language: str,
    config: Any,
) -> str:
    prefix = _active_shard_prefix.get()
    if prefix and table == "memory_units":
        table = f"{prefix}_memory_units"
    return await _orig_build_bm25_query_text(
        conn,
        dialect,
        tokens=tokens,
        query_text=query_text,
        table=table,
        language=language,
        config=config,
    )


@functools.wraps(_orig_plan_bank_vector_indexes)
async def _sharded_plan_bank_vector_indexes(
    conn: Any,
    schema: str,
    bank_id: str,
    *,
    trigger: Any = _vih_mod.CoverageTrigger.FULL,
) -> Any:
    store = get_memories()
    is_sharded_fn = getattr(store, "is_sharded_on_conn", None)
    if callable(is_sharded_fn) and await is_sharded_fn(conn, schema, bank_id):
        return _vih_mod.BankIndexPlan(bank_id=bank_id)
    return await _orig_plan_bank_vector_indexes(conn, schema, bank_id, trigger=trigger)


def _iter_pg_submodules() -> dict[str, ModuleType]:
    discovered: dict[str, ModuleType] = {}
    for mod_info in pkgutil.iter_modules(_pg_pkg.__path__):
        full_name = f"{_pg_pkg.__name__}.{mod_info.name}"
        discovered[mod_info.name] = importlib.import_module(full_name)
    return discovered


def _rebind_module_attrs(modules: list[ModuleType]) -> None:
    for mod in modules:
        for attr_name, val in list(vars(mod).items()):
            if val is _orig_fq_store_table or val is _sharded_fq_store_table:
                setattr(mod, attr_name, _sharded_fq_store_table)
            elif val is _orig_fq_store_table_explicit or val is _sharded_fq_store_table_explicit:
                setattr(mod, attr_name, _sharded_fq_store_table_explicit)
            elif val is _orig_build_bm25_query_text or val is _sharded_build_bm25_query_text:
                setattr(mod, attr_name, _sharded_build_bm25_query_text)
            elif (
                val is _orig_select_selective_bm25_tokens
                or val is _sharded_select_selective_bm25_tokens
            ):
                setattr(mod, attr_name, _sharded_select_selective_bm25_tokens)
            elif val is _orig_plan_bank_vector_indexes or val is _sharded_plan_bank_vector_indexes:
                setattr(mod, attr_name, _sharded_plan_bank_vector_indexes)


def _install_engine_seams() -> None:
    global _orig_delete_bank, _orig_run_consolidation_reconcile

    from hindsight_api.engine import maintenance as maint_mod
    from hindsight_api.engine import memory_engine as me_mod

    engine_cls = me_mod.MemoryEngine
    if _orig_delete_bank is None:
        _orig_delete_bank = engine_cls.delete_bank
    delete_sig = inspect.signature(_orig_delete_bank)

    @functools.wraps(_orig_delete_bank)
    async def _sharded_delete_bank(self: Any, *args: Any, **kwargs: Any) -> Any:
        bound = delete_sig.bind(self, *args, **kwargs)
        bound.apply_defaults()
        result = await _orig_delete_bank(self, *args, **kwargs)
        if (
            bound.arguments.get("delete_bank_profile")
            and not bound.arguments.get("fact_type")
            and not bound.arguments.get("_knowledge_bank")
        ):
            store = get_memories()
            if getattr(store, "_drop_bank_storage_on_delete", False):
                await store.drop_bank_storage(bound.arguments["bank_id"])
        return result

    if getattr(engine_cls.delete_bank, "_omh_sharding_seam", False) is False:
        _sharded_delete_bank._omh_sharding_seam = True  # type: ignore[attr-defined]
        engine_cls.delete_bank = _sharded_delete_bank  # type: ignore[method-assign]

    loop_cls = maint_mod.MaintenanceLoop
    if _orig_run_consolidation_reconcile is None:
        _orig_run_consolidation_reconcile = loop_cls._run_reconcile

    @functools.wraps(_orig_run_consolidation_reconcile)
    async def _sharded_run_reconcile(self: Any, *args: Any, **kwargs: Any) -> Any:
        result = await _orig_run_consolidation_reconcile(self, *args, **kwargs)
        if self._engine is not None:
            store = get_memories()
            reconcile_fn = getattr(store, "reconcile_sharded_consolidation", None)
            if callable(reconcile_fn):
                await reconcile_fn(self._engine, stop_event=getattr(self, "_stop", None))
        return result

    if getattr(loop_cls._run_reconcile, "_omh_sharding_seam", False) is False:
        _sharded_run_reconcile._omh_sharding_seam = True  # type: ignore[attr-defined]
        loop_cls._run_reconcile = _sharded_run_reconcile  # type: ignore[method-assign]


def verify_seam_contracts() -> None:
    """Fail fast with an actionable ``RuntimeError`` if any upstream seam contract drifted."""
    from hindsight_api.engine import maintenance as maint_mod
    from hindsight_api.engine import memory_engine as me_mod

    if _schema_mod.fq_store_table is not _sharded_fq_store_table:
        raise RuntimeError("Seam contract violation: schema.fq_store_table is not bound")
    if _schema_mod.fq_store_table_explicit is not _sharded_fq_store_table_explicit:
        raise RuntimeError("Seam contract violation: schema.fq_store_table_explicit is not bound")
    if _postgres_mod.fq_store_table is not _sharded_fq_store_table:
        raise RuntimeError("Seam contract violation: postgres.fq_store_table is not bound")
    if _postgres_mod.fq_store_table_explicit is not _sharded_fq_store_table_explicit:
        raise RuntimeError("Seam contract violation: postgres.fq_store_table_explicit is not bound")

    pg_mods = _iter_pg_submodules()
    for mod_name in _REQUIRED_PG_HOLDOUT_MODULES:
        mod = pg_mods.get(mod_name)
        if mod is None:
            raise RuntimeError(
                f"Seam contract violation: required module hindsight_api.engine.memories.pg.{mod_name} missing"
            )
        if getattr(mod, "fq_table", None) is not _sharded_fq_store_table:
            raise RuntimeError(
                f"Seam contract violation: pg.{mod_name}.fq_table was not rebound to sharded resolver"
            )

    if _bm25_mod.build_bm25_query_text is not _sharded_build_bm25_query_text:
        raise RuntimeError("Seam contract violation: bm25_term_selection.build_bm25_query_text not bound")
    if _bm25_mod.select_selective_bm25_tokens is not _sharded_select_selective_bm25_tokens:
        raise RuntimeError(
            "Seam contract violation: bm25_term_selection.select_selective_bm25_tokens not bound"
        )
    if getattr(pg_mods["recall"], "build_bm25_query_text", None) is not _sharded_build_bm25_query_text:
        raise RuntimeError("Seam contract violation: pg.recall.build_bm25_query_text not bound")

    for label, fn, expected_params in (
        ("select_selective_bm25_tokens", _orig_select_selective_bm25_tokens, {"schema", "table", "language", "max_terms"}),
        ("build_bm25_query_text", _orig_build_bm25_query_text, {"tokens", "query_text", "table", "language", "config"}),
        ("plan_bank_vector_indexes", _orig_plan_bank_vector_indexes, {"conn", "schema", "bank_id", "trigger"}),
        ("MemoryEngine.delete_bank", _orig_delete_bank, {"bank_id", "fact_type", "delete_bank_profile"}),
    ):
        if fn is None:
            raise RuntimeError(f"Seam contract violation: original callable for {label} was not captured")
        actual_params = set(inspect.signature(fn).parameters)
        missing = expected_params - actual_params
        if missing:
            raise RuntimeError(
                f"Seam contract violation: {label} signature missing expected parameter(s) {sorted(missing)}"
            )

    if _vih_mod.plan_bank_vector_indexes is not _sharded_plan_bank_vector_indexes:
        raise RuntimeError("Seam contract violation: vector_index_health.plan_bank_vector_indexes not bound")
    if not getattr(me_mod.MemoryEngine.delete_bank, "_omh_sharding_seam", False):
        raise RuntimeError("Seam contract violation: MemoryEngine.delete_bank seam not installed")
    if not getattr(maint_mod.MaintenanceLoop._run_reconcile, "_omh_sharding_seam", False):
        raise RuntimeError("Seam contract violation: MaintenanceLoop._run_reconcile seam not installed")

    if not _is_oracle():
        with shard_prefix_scope("bank_00000000"):
            resolved_mu = _schema_mod.fq_store_table("memory_units")
            resolved_banks = _schema_mod.fq_store_table("banks")
            explicit_doc = _schema_mod.fq_store_table_explicit("documents", "tenant_probe")
            explicit_att = _schema_mod.fq_store_table_explicit("attachments", "tenant_probe")
        if not resolved_mu.endswith('."bank_00000000_memory_units"'):
            raise RuntimeError(f"Seam contract violation: unexpected sharded fq_store_table output {resolved_mu!r}")
        if "bank_00000000" in resolved_banks:
            raise RuntimeError(f"Seam contract violation: control table 'banks' was rewritten to {resolved_banks!r}")
        if explicit_doc != '"tenant_probe"."bank_00000000_documents"':
            raise RuntimeError(f"Seam contract violation: unexpected explicit doc output {explicit_doc!r}")
        if explicit_att != '"tenant_probe".attachments':
            raise RuntimeError(f"Seam contract violation: control table 'attachments' rewritten to {explicit_att!r}")


def install_sharding_seams() -> None:
    """Idempotently install all runtime sharding seams and verify upstream contracts."""
    with _install_lock:
        pg_submodules = _iter_pg_submodules()
        loaded_api_mods = [
            m
            for name, m in list(sys.modules.items())
            if isinstance(m, ModuleType) and name.startswith("hindsight_api.")
        ]
        _rebind_module_attrs(
            [_schema_mod, _postgres_mod, _bm25_mod, _vih_mod, *pg_submodules.values(), *loaded_api_mods]
        )
        _install_engine_seams()
        verify_seam_contracts()
