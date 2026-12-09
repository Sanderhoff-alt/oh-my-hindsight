"""Isolated runtime seams and fail-fast contract verification for pg-bank-sharding."""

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
from typing import Any, cast

from hindsight_api.config import DEFAULT_DATABASE_SCHEMA
from hindsight_api.engine import schema as _schema_mod
from hindsight_api.engine import vector_index_health as _vih_mod
from hindsight_api.engine.memories import get_memories
from hindsight_api.engine.memories import pg as _pg_pkg
from hindsight_api.engine.memories import postgres as _postgres_mod
from hindsight_api.engine.schema import STORE_TABLES, _is_oracle, get_current_schema
from hindsight_api.engine.search import bm25_term_selection as _bm25_mod

from pg_bank_sharding._vector_indexes import (
    routed_apply_bank_index_plan,
    routed_drop_orphaned_bank_indexes,
    routed_plan_bank_vector_indexes,
)
from pg_bank_sharding.router import fq_ident, quote_ident

_active_shard_prefix: ContextVar[str | None] = ContextVar("omh_pg_bank_sharding_active_prefix", default=None)
_active_route_ctx: ContextVar[tuple[str, str, str | None] | None] = ContextVar(
    "omh_pg_bank_sharding_active_route_ctx",
    default=None,
)

_REQUIRED_PG_HOLDOUT_MODULES = ("entity_resolver", "links", "recall", "link_expansion")
_install_lock = threading.Lock()

_orig_fq_store_table = _schema_mod.fq_store_table
_orig_fq_store_table_explicit = _schema_mod.fq_store_table_explicit
_orig_build_bm25_query_text = _bm25_mod.build_bm25_query_text
_orig_select_selective_bm25_tokens = _bm25_mod.select_selective_bm25_tokens
_orig_plan_bank_vector_indexes = _vih_mod.plan_bank_vector_indexes
_orig_apply_bank_index_plan = _vih_mod.apply_bank_index_plan
_orig_reconcile_bank_vector_indexes = _vih_mod.reconcile_bank_vector_indexes
_orig_drop_orphaned_bank_indexes = _vih_mod.drop_orphaned_bank_indexes
_orig_delete_bank: Any = None
_orig_run_consolidation_reconcile: Any = None


def get_active_shard_prefix() -> str | None:
    """Return the active per-bank shard table prefix in the current task context, or None."""
    return _active_shard_prefix.get()


def get_active_route_ctx() -> tuple[str, str, str | None] | None:
    """Return ``(schema, bank_id, prefix)`` for the active routed bank call, or None."""
    return _active_route_ctx.get()


@contextmanager
def _scope_vars(prefix: str | None, route_ctx: tuple[str, str, str | None] | None) -> Iterator[None]:
    p_tok = _active_shard_prefix.set(prefix or None)
    r_tok = _active_route_ctx.set(route_ctx)
    try:
        yield
    finally:
        _active_route_ctx.reset(r_tok)
        _active_shard_prefix.reset(p_tok)


@contextmanager
def shard_prefix_scope(prefix: str | None) -> Iterator[None]:
    """Scope ``STORE_TABLES`` SQL resolution in the current task to ``prefix``."""
    with _scope_vars(prefix, None):
        yield


@contextmanager
def shard_route_scope(schema: str, bank_id: str, prefix: str | None) -> Iterator[None]:
    """Scope ``STORE_TABLES`` SQL resolution to ``(schema, bank_id, prefix)``."""
    normalized = prefix or None
    with _scope_vars(normalized, (schema, bank_id, normalized)):
        yield


@functools.wraps(_orig_fq_store_table)
def _sharded_fq_store_table(table_name: str) -> str:
    prefix = _active_shard_prefix.get()
    if prefix and table_name in STORE_TABLES and not _is_oracle():
        return fq_ident(get_current_schema() or DEFAULT_DATABASE_SCHEMA, f"{prefix}_{table_name}")
    return _orig_fq_store_table(table_name)


@functools.wraps(_orig_fq_store_table_explicit)
def _sharded_fq_store_table_explicit(table: str, schema: str | None = None) -> str:
    prefix = _active_shard_prefix.get()
    if prefix and table in STORE_TABLES and not _is_oracle():
        return fq_ident(schema, f"{prefix}_{table}") if schema else quote_ident(f"{prefix}_{table}")
    return _orig_fq_store_table_explicit(table, schema)


def _wrap_bm25_table_arg(fn: Any) -> Any:
    @functools.wraps(fn)
    async def _wrapped(*args: Any, table: str, **kwargs: Any) -> Any:
        if (prefix := _active_shard_prefix.get()) and table == "memory_units":
            table = f"{prefix}_memory_units"
        return await fn(*args, table=table, **kwargs)

    return _wrapped


_sharded_select_selective_bm25_tokens = _wrap_bm25_table_arg(_orig_select_selective_bm25_tokens)
_sharded_build_bm25_query_text = _wrap_bm25_table_arg(_orig_build_bm25_query_text)


@functools.wraps(_orig_plan_bank_vector_indexes)
async def _sharded_plan_bank_vector_indexes(
    conn: Any,
    schema: str,
    bank_id: str,
    *,
    trigger: Any = _vih_mod.CoverageTrigger.FULL,
) -> Any:
    return await routed_plan_bank_vector_indexes(
        _orig_plan_bank_vector_indexes,
        conn,
        schema,
        bank_id,
        trigger=trigger,
    )


@functools.wraps(_orig_apply_bank_index_plan)
async def _sharded_apply_bank_index_plan(
    conn: Any,
    schema: str,
    index_clause: str,
    plan: Any,
    *,
    dry_run: bool = False,
) -> Any:
    return await routed_apply_bank_index_plan(
        _orig_apply_bank_index_plan,
        conn,
        schema,
        index_clause,
        plan,
        dry_run=dry_run,
    )


@functools.wraps(_orig_reconcile_bank_vector_indexes)
async def _sharded_reconcile_bank_vector_indexes(*args: Any, **kwargs: Any) -> Any:
    store: Any = get_memories()
    if not callable(getattr(store, "operation", None)):
        return await _orig_reconcile_bank_vector_indexes(*args, **kwargs)
    bound = inspect.signature(_orig_reconcile_bank_vector_indexes).bind_partial(*args, **kwargs).arguments
    async with store.operation():
        async with store._scoped_bank_route(bound["bank_id"], conn_or_pool=bound["conn"], schema=bound["schema"]):
            return await _orig_reconcile_bank_vector_indexes(*args, **kwargs)


@functools.wraps(_orig_drop_orphaned_bank_indexes)
async def _sharded_drop_orphaned_bank_indexes(
    conn: Any,
    schema: str,
    *,
    dry_run: bool = False,
) -> Any:
    return await routed_drop_orphaned_bank_indexes(
        _orig_drop_orphaned_bank_indexes,
        conn,
        schema,
        dry_run=dry_run,
    )


_SEAM_PAIRS: tuple[tuple[Any, Any], ...] = (
    (_orig_fq_store_table, _sharded_fq_store_table),
    (_orig_fq_store_table_explicit, _sharded_fq_store_table_explicit),
    (_orig_build_bm25_query_text, _sharded_build_bm25_query_text),
    (_orig_select_selective_bm25_tokens, _sharded_select_selective_bm25_tokens),
    (_orig_plan_bank_vector_indexes, _sharded_plan_bank_vector_indexes),
    (_orig_apply_bank_index_plan, _sharded_apply_bank_index_plan),
    (_orig_reconcile_bank_vector_indexes, _sharded_reconcile_bank_vector_indexes),
    (_orig_drop_orphaned_bank_indexes, _sharded_drop_orphaned_bank_indexes),
)


def _iter_pg_submodules() -> dict[str, ModuleType]:
    return {
        info.name: importlib.import_module(f"{_pg_pkg.__name__}.{info.name}")
        for info in pkgutil.iter_modules(_pg_pkg.__path__)
    }


def _rebind_module_attrs(modules: list[ModuleType]) -> None:
    for mod in modules:
        for attr_name, val in list(vars(mod).items()):
            for orig_fn, sharded_fn in _SEAM_PAIRS:
                if val is orig_fn or val is sharded_fn:
                    setattr(mod, attr_name, sharded_fn)
                    break


def _wrap_engine_operation(original: Any, sig: inspect.Signature) -> Any:
    @functools.wraps(original)
    async def protected(self: Any, *args: Any, **kwargs: Any) -> Any:
        store: Any = get_memories()
        operation = getattr(store, "operation", None)
        if not callable(operation):
            return await original(self, *args, **kwargs)
        bound = sig.bind_partial(self, *args, **kwargs)
        request = bound.arguments.get("request_context")
        if request is not None:
            await self._authenticate_tenant(request)
        bank = bound.arguments.get("bank_id")
        if bank is None and isinstance(bound.arguments.get("task_dict"), dict):
            bank = bound.arguments["task_dict"].get("bank_id")
        async with operation():
            # Storage acquires lazily on first touch. Bank creation is the
            # core-row-lock boundary and must protect before taking that lock.
            if bank is not None and original.__name__ == "_ensure_bank_exists":
                async with store._scoped_bank_route(bank):
                    pass
            return await original(self, *args, **kwargs)

    cast(Any, protected)._omh_operation_seam = True
    return protected


def _install_delete_bank_seam(engine_cls: Any) -> None:
    global _orig_delete_bank
    if _orig_delete_bank is None:
        _orig_delete_bank = engine_cls.delete_bank
    delete_sig = inspect.signature(_orig_delete_bank)

    @functools.wraps(_orig_delete_bank)
    async def _sharded_delete_bank(self: Any, *args: Any, **kwargs: Any) -> Any:
        bound = delete_sig.bind(self, *args, **kwargs)
        bound.apply_defaults()
        full_delete = (
            bound.arguments.get("delete_bank_profile")
            and not bound.arguments.get("fact_type")
            and not bound.arguments.get("_knowledge_bank")
        )
        store: Any = get_memories()
        lifecycle = getattr(store, "bank_lifecycle", None)
        if full_delete and callable(lifecycle):
            await self._authenticate_tenant(bound.arguments["request_context"])
            async with lifecycle([bound.arguments["bank_id"]]):
                result = await _orig_delete_bank(self, *args, **kwargs)
                from pg_bank_sharding.promotion import Promotion

                await Promotion(store).cancel_deleted(bound.arguments["bank_id"], store._schema())
                await store.drop_bank_storage(bound.arguments["bank_id"])
                return result
        if callable(getattr(store, "operation", None)):
            await self._authenticate_tenant(bound.arguments["request_context"])
            async with store.operation():
                return await _orig_delete_bank(self, *args, **kwargs)
        return await _orig_delete_bank(self, *args, **kwargs)

    if not getattr(engine_cls.delete_bank, "_omh_sharding_seam", False):
        cast(Any, _sharded_delete_bank)._omh_sharding_seam = True
        engine_cls.delete_bank = _sharded_delete_bank


def _install_operation_seams(engine_cls: Any) -> None:
    for name, fn in list(engine_cls.__dict__.items()):
        if name == "delete_bank" or not inspect.iscoroutinefunction(fn):
            continue
        signature = inspect.signature(fn)
        if not ({"bank_id", "task_dict"} & set(signature.parameters)) or getattr(fn, "_omh_operation_seam", False):
            continue
        setattr(engine_cls, name, _wrap_engine_operation(fn, signature))


def _install_reconcile_seam(loop_cls: Any) -> None:
    global _orig_run_consolidation_reconcile
    if _orig_run_consolidation_reconcile is None:
        _orig_run_consolidation_reconcile = loop_cls._run_reconcile

    @functools.wraps(_orig_run_consolidation_reconcile)
    async def _sharded_run_reconcile(self: Any, *args: Any, **kwargs: Any) -> Any:
        result = await _orig_run_consolidation_reconcile(self, *args, **kwargs)
        if self._engine is not None:
            reconcile_fn = getattr(get_memories(), "reconcile_sharded_consolidation", None)
            if callable(reconcile_fn):
                await reconcile_fn(self._engine, stop_event=getattr(self, "_stop", None))
        return result

    if not getattr(loop_cls._run_reconcile, "_omh_sharding_seam", False):
        cast(Any, _sharded_run_reconcile)._omh_sharding_seam = True
        loop_cls._run_reconcile = _sharded_run_reconcile


def _install_engine_seams() -> None:
    from hindsight_api.engine import maintenance as maint_mod
    from hindsight_api.engine import memory_engine as me_mod

    _install_delete_bank_seam(me_mod.MemoryEngine)
    _install_operation_seams(me_mod.MemoryEngine)
    _install_reconcile_seam(maint_mod.MaintenanceLoop)


def _verify_engine_contracts(me_mod: Any, maint_mod: Any) -> None:
    from hindsight_api.engine.db.postgresql import PostgresConnection

    authenticate = me_mod.MemoryEngine._authenticate_tenant
    if "request_context" not in inspect.signature(authenticate).parameters or "authenticated_schema" not in inspect.getsource(authenticate):
        raise RuntimeError("Tenant authentication/cache contract changed")
    if not {"self"}.issubset(inspect.signature(PostgresConnection.transaction).parameters):
        raise RuntimeError("Transaction boundary contract changed")
    for name in ("retain_async", "recall_async", "invalidate_memory", "restore_memory"):
        method = getattr(me_mod.MemoryEngine, name, None)
        if method is not None and "bank_id" in inspect.signature(method).parameters and not getattr(method, "_omh_operation_seam", False):
            raise RuntimeError(f"Operation protection missing for {name}")
    if not getattr(me_mod.MemoryEngine.delete_bank, "_omh_sharding_seam", False):
        raise RuntimeError("Seam contract violation: MemoryEngine.delete_bank seam not installed")
    if not getattr(maint_mod.MaintenanceLoop._run_reconcile, "_omh_sharding_seam", False):
        raise RuntimeError("Seam contract violation: MaintenanceLoop._run_reconcile seam not installed")


def _verify_module_rebindings(pg_mods: dict[str, ModuleType]) -> None:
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

    for mod, attr, expected, label in (
        (_schema_mod, "fq_store_table", _sharded_fq_store_table, "schema.fq_store_table"),
        (_schema_mod, "fq_store_table_explicit", _sharded_fq_store_table_explicit, "schema.fq_store_table_explicit"),
        (_postgres_mod, "fq_store_table", _sharded_fq_store_table, "postgres.fq_store_table"),
        (_postgres_mod, "fq_store_table_explicit", _sharded_fq_store_table_explicit, "postgres.fq_store_table_explicit"),
        (_bm25_mod, "build_bm25_query_text", _sharded_build_bm25_query_text, "bm25_term_selection.build_bm25_query_text"),
        (
            _bm25_mod,
            "select_selective_bm25_tokens",
            _sharded_select_selective_bm25_tokens,
            "bm25_term_selection.select_selective_bm25_tokens",
        ),
        (pg_mods["recall"], "build_bm25_query_text", _sharded_build_bm25_query_text, "pg.recall.build_bm25_query_text"),
        (_vih_mod, "plan_bank_vector_indexes", _sharded_plan_bank_vector_indexes, "vector_index_health.plan_bank_vector_indexes"),
        (_vih_mod, "apply_bank_index_plan", _sharded_apply_bank_index_plan, "vector_index_health.apply_bank_index_plan"),
        (_vih_mod, "drop_orphaned_bank_indexes", _sharded_drop_orphaned_bank_indexes, "vector_index_health.drop_orphaned_bank_indexes"),
    ):
        if getattr(mod, attr, None) is not expected:
            raise RuntimeError(f"Seam contract violation: {label} is not bound")


def _verify_original_signatures() -> None:
    for label, fn, expected_params in (
        ("select_selective_bm25_tokens", _orig_select_selective_bm25_tokens, {"schema", "table", "language", "max_terms"}),
        ("build_bm25_query_text", _orig_build_bm25_query_text, {"tokens", "query_text", "table", "language", "config"}),
        ("plan_bank_vector_indexes", _orig_plan_bank_vector_indexes, {"conn", "schema", "bank_id", "trigger"}),
        ("apply_bank_index_plan", _orig_apply_bank_index_plan, {"conn", "schema", "index_clause", "plan", "dry_run"}),
        ("reconcile_bank_vector_indexes", _orig_reconcile_bank_vector_indexes, {"conn", "schema", "bank_id"}),
        ("drop_orphaned_bank_indexes", _orig_drop_orphaned_bank_indexes, {"conn", "schema", "dry_run"}),
        ("MemoryEngine.delete_bank", _orig_delete_bank, {"bank_id", "fact_type", "delete_bank_profile"}),
    ):
        if fn is None:
            raise RuntimeError(f"Seam contract violation: original callable for {label} was not captured")
        missing = expected_params - set(inspect.signature(fn).parameters)
        if missing:
            raise RuntimeError(
                f"Seam contract violation: {label} signature missing expected parameter(s) {sorted(missing)}"
            )


def _verify_sharded_table_resolution() -> None:
    if _is_oracle():
        return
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


def verify_seam_contracts() -> None:
    """Fail fast with an actionable ``RuntimeError`` if any upstream seam contract drifted."""
    from hindsight_api.engine import maintenance as maint_mod
    from hindsight_api.engine import memory_engine as me_mod

    _verify_engine_contracts(me_mod, maint_mod)
    _verify_module_rebindings(_iter_pg_submodules())
    _verify_original_signatures()
    _verify_sharded_table_resolution()


def install_sharding_seams() -> None:
    """Idempotently install all runtime sharding seams and verify upstream contracts."""
    with _install_lock:
        pg_submodules = _iter_pg_submodules()
        loaded_api_mods = [
            m for name, m in list(sys.modules.items()) if isinstance(m, ModuleType) and name.startswith("hindsight_api.")
        ]
        _rebind_module_attrs(
            [_schema_mod, _postgres_mod, _bm25_mod, _vih_mod, *pg_submodules.values(), *loaded_api_mods]
        )
        _install_engine_seams()
        verify_seam_contracts()
