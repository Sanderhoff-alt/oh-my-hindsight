"""Composite extension wrappers for Hindsight's 6 composable extension points."""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Awaitable, Callable, Sequence
from fnmatch import fnmatchcase
from typing import TYPE_CHECKING, Any, ClassVar, Generic, TypeVar, cast

from fastapi import APIRouter
from hindsight_api.extensions.base import Extension
from hindsight_api.extensions.http import HttpExtension
from hindsight_api.extensions.llm_request import LLMRequestExtension, LLMRequestOverrides, LLMRequestTarget
from hindsight_api.extensions.loader import resolve_class_path
from hindsight_api.extensions.mcp import MCPExtension
from hindsight_api.extensions.memory_defense import DefenseAction, DefenseDecision, DefensePolicy, MemoryDefenseExtension
from hindsight_api.extensions.model_call import ModelCall, ModelCallExtension, OperationRun
from hindsight_api.extensions.operation_validator import (
    BankListContext, BankListResult, BankListScope, ConsolidationActionsContext,
    KnowledgeBankListContext, MemoryReview, OperationValidatorExtension,
    RetainFactsContext, TagScopeContext, ValidationResult, resolve_reviews,
)

if TYPE_CHECKING:
    from fastmcp import FastMCP
    from hindsight_api import MemoryEngine
    from hindsight_api.extensions.context import ExtensionContext
    from hindsight_api.models import RequestContext

logger = logging.getLogger(__name__)
TExt = TypeVar("TExt", bound=Extension)


def _resolve_children(
    config: dict[str, str], base_class: type[TExt], children: Sequence[TExt] | None
) -> list[TExt]:
    if children is not None:
        return list(children)
    targets = [item.strip() for item in config.get("targets", "").split(",") if item.strip()]
    if not targets:
        raise ValueError(f"Composite extension for {base_class.__name__} requires non-empty 'targets' configuration")
    return [
        resolve_class_path(path, base_class)({k[len(f"target_{idx}_") :]: v for k, v in config.items() if k.startswith(f"target_{idx}_")})
        for idx, path in enumerate(targets)
    ]


async def _broadcast_reraise_first(
    children: Sequence[Any], call_fn: Callable[[Any], Awaitable[Any]], err_fmt: str, *err_args: Any
) -> None:
    first_error: BaseException | None = None
    for child in children:
        try:
            await call_fn(child)
        except BaseException as exc:
            if first_error is None:
                first_error = exc
            logger.exception(err_fmt, *err_args, type(child).__name__)
    if first_error is not None:
        raise first_error


class _CompositeLifecycleMixin(Generic[TExt]):
    """Shared initialization, context, and lifecycle forwarding for all composite extensions."""

    _child_base_cls: ClassVar[type[Any]]
    children: list[TExt]

    def __init__(self, config: dict[str, str] | None = None, *, children: Sequence[TExt] | None = None) -> None:
        cfg = dict(config or {})
        cast(Any, super()).__init__(cfg)
        self.children = _resolve_children(cfg, self._child_base_cls, children)

    def set_context(self, context: "ExtensionContext") -> None:
        cast(Any, super()).set_context(context)
        for child in self.children:
            child.set_context(context)

    @classmethod
    def alembic_version_locations(cls) -> list[str]:
        return []

    async def on_startup(self) -> None:
        for child in self.children:
            await child.on_startup()

    async def on_shutdown(self) -> None:
        await _broadcast_reraise_first(self.children, lambda c: c.on_shutdown(), "Error shutting down child extension %s")


def _iter_router_routes(router: Any, prefix: str = "") -> Sequence[tuple[str, list[str]]]:
    """Flatten direct and nested (`include_router`) FastAPI routes into ``(path, methods)`` pairs."""
    collected: list[tuple[str, list[str]]] = []
    for route in router.routes:
        if hasattr(route, "original_router") and hasattr(route, "include_context"):
            collected.extend(_iter_router_routes(route.original_router, prefix + (getattr(route.include_context, "prefix", "") or "")))
        else:
            methods = getattr(route, "methods", None)
            collected.append((prefix + str(getattr(route, "path", "")), sorted(str(m).upper() for m in methods) if methods else ["WS"]))
    return collected


def _apply_unknown_params_routes_recursive(router: Any) -> None:
    from hindsight_api.api.unknown_params import use_unknown_params_routes

    use_unknown_params_routes(router)
    for route in router.routes:
        if hasattr(route, "original_router"):
            _apply_unknown_params_routes_recursive(route.original_router)


class CompositeHttpExtension(_CompositeLifecycleMixin[HttpExtension], HttpExtension):
    """Composes multiple HttpExtension instances with fail-fast route collision checks."""

    _child_base_cls = HttpExtension

    def _build_combined_router(self, memory: "MemoryEngine", getter_name: str) -> tuple[APIRouter, int]:
        if self._context is None and (ext_ctx := getattr(memory, "_ext_ctx", None)) is not None:
            self.set_context(ext_ctx)

        combined, seen, route_count = APIRouter(), {}, 0
        for child in self.children:
            if (sub_router := getattr(child, getter_name)(memory)) is None:
                continue
            child_name = type(child).__name__
            for path, method_keys in _iter_router_routes(sub_router):
                for method in method_keys:
                    if (method, path) in seen:
                        raise ValueError(
                            f"Duplicate HTTP route ({method}, {path!r}) registered by {child_name} (already registered by {seen[(method, path)]})"
                        )
                    seen[(method, path)] = child_name
                route_count += 1
            combined.include_router(sub_router)

        _apply_unknown_params_routes_recursive(combined)
        return combined, route_count

    def get_router(self, memory: "MemoryEngine") -> APIRouter:
        return self._build_combined_router(memory, "get_router")[0]

    def get_root_router(self, memory: "MemoryEngine") -> APIRouter | None:
        combined, count = self._build_combined_router(memory, "get_root_router")
        return combined if count > 0 else None


def _extract_mcp_tool_names(mcp: Any) -> set[str]:
    if hasattr(mcp, "_tool_manager") and hasattr(mcp._tool_manager, "_tools"):
        return set(mcp._tool_manager._tools.keys())
    if hasattr(mcp, "_local_provider") and hasattr(mcp._local_provider, "_components"):
        return {k.split(":", 1)[1].split("@", 1)[0] for k in mcp._local_provider._components if isinstance(k, str) and k.startswith("tool:")}
    for attr in ("tools", "_tools"):
        if isinstance(mapping := getattr(mcp, attr, None), dict):
            return set(mapping.keys())
    return set()


class _MCPCollisionGuard:
    """Transparent proxy over FastMCP that rejects colliding tool names fail-fast."""

    def __init__(self, mcp: Any, seen: dict[str, str], owner: str) -> None:
        self._mcp, self._seen, self._owner = mcp, seen, owner

    def _claim(self, tool_name: str) -> None:
        if tool_name in self._seen:
            raise ValueError(f"Duplicate MCP tool {tool_name!r} registered by {self._owner} (already registered by {self._seen[tool_name]})")
        self._seen[tool_name] = self._owner

    def add_tool(self, tool: Any, *args: Any, **kwargs: Any) -> Any:
        if name := kwargs.get("name") or getattr(tool, "name", None) or getattr(tool, "__name__", None) or getattr(getattr(tool, "fn", None), "__name__", None):
            self._claim(str(name))
        return self._mcp.add_tool(tool, *args, **kwargs)

    def tool(self, *args: Any, **kwargs: Any) -> Any:
        if args and callable(args[0]):
            self._claim(str(kwargs.get("name") or args[0].__name__))
            return self._mcp.tool(*args, **kwargs)

        explicit_name = kwargs.get("name") or (args[0] if args and isinstance(args[0], str) else None)
        decorator = self._mcp.tool(*args, **kwargs)
        if not callable(decorator):  # pragma: no cover
            return decorator

        def _guarded(fn: Callable[..., Any]) -> Any:
            self._claim(str(explicit_name or getattr(fn, "__name__", "")))
            return decorator(fn)

        return _guarded

    def __getattr__(self, item: str) -> Any:
        return getattr(self._mcp, item)


class CompositeMCPExtension(_CompositeLifecycleMixin[MCPExtension], MCPExtension):
    """Composes multiple MCPExtension instances with fail-fast tool name collision checks."""

    _child_base_cls = MCPExtension

    def register_tools(self, mcp: "FastMCP", memory: "MemoryEngine") -> None:
        seen = {name: "<existing>" for name in _extract_mcp_tool_names(mcp)}
        for child in self.children:
            owner = type(child).__name__
            before = _extract_mcp_tool_names(mcp)
            child.register_tools(cast(Any, _MCPCollisionGuard(mcp, seen, owner)), memory)
            for name in _extract_mcp_tool_names(mcp) - before:
                seen.setdefault(name, owner)


_ENRICHMENT_FIELDS = ("contents", "tags", "tags_match", "tag_groups")
_GLOB_META = frozenset("*?[")

_VALIDATE_HOOKS = (
    "precheck", "validate_retain", "validate_recall", "validate_reflect", "validate_consolidate",
    "validate_mental_model_get", "validate_mental_model_refresh", "validate_mental_model_candidate",
    "validate_memory_update", "validate_bank_read", "validate_bank_write", "validate_create_bank",
    "validate_import", "validate_knowledge_bank_read", "validate_knowledge_bank_write", "validate_create_knowledge_bank",
)
_COMPLETE_HOOKS = (
    "on_retain_complete", "on_recall_complete", "on_reflect_complete", "on_consolidate_complete",
    "on_file_convert_complete", "on_mental_model_get_complete", "on_mental_model_refresh_complete",
    "on_memory_update_complete", "on_session_turns_appended", "on_session_search_complete",
    "on_knowledge_bank_search_complete",
    "on_knowledge_bank_ingest_complete", "on_knowledge_bank_delete_complete",
)


def _bind_hook(hook_name: str, *, is_validate: bool) -> Callable[..., Awaitable[Any]]:
    if is_validate:
        async def _hook(self: "CompositeOperationValidator", ctx: Any) -> ValidationResult:
            return await self._run_validate_chain(hook_name, ctx)
    else:
        async def _hook(self: "CompositeOperationValidator", result: Any) -> None:  # type: ignore[misc]
            await self._run_complete_broadcast(hook_name, result)

    _hook.__name__ = hook_name
    _hook.__qualname__ = f"CompositeOperationValidator.{hook_name}"
    return _hook


def _is_pattern_subset(candidate: str, container: str) -> bool:
    if candidate == container or container == "*":
        return True
    if not any(ch in _GLOB_META for ch in candidate):
        return fnmatchcase(candidate, container)
    return (
        candidate.endswith("*") and container.endswith("*")
        and not any(ch in _GLOB_META for ch in candidate[:-1])
        and not any(ch in _GLOB_META for ch in container[:-1])
        and candidate[:-1].startswith(container[:-1])
    )


def _intersect_write_tag_patterns(pattern_lists: list[list[str]]) -> list[str]:
    current = list(dict.fromkeys(pattern_lists[0]))
    for other_raw in pattern_lists[1:]:
        other = list(dict.fromkeys(other_raw))
        current = list(dict.fromkeys([
            *(p for p in current if any(_is_pattern_subset(p, o) for o in other)),
            *(o for o in other if any(_is_pattern_subset(o, p) for p in current)),
        ]))
    return current


def _child_implements_hook(child: Any, hook_name: str) -> bool:
    impl = getattr(type(child), hook_name, None)
    return impl is not None and impl is not getattr(OperationValidatorExtension, hook_name, None)


class CompositeOperationValidator(_CompositeLifecycleMixin[OperationValidatorExtension], OperationValidatorExtension):
    """Composes multiple OperationValidatorExtension instances across validation, broadcast, and filter hooks."""

    _child_base_cls = OperationValidatorExtension

    async def _run_validate_chain(self, hook_name: str, ctx: Any) -> ValidationResult:
        ctx_fields = {f.name for f in dataclasses.fields(ctx)} if dataclasses.is_dataclass(ctx) else set()
        enrichment: dict[str, Any] = {}
        current_ctx = ctx
        for child in self.children:
            result = await getattr(child, hook_name)(current_ctx)
            if not result.allowed:
                return result
            updates: dict[str, Any] = {}
            for name in _ENRICHMENT_FIELDS:
                if (val := getattr(result, name, None)) is not None:
                    enrichment[name] = val
                    if name in ctx_fields:
                        updates[name] = val
            if updates:
                current_ctx = dataclasses.replace(current_ctx, **updates)
        return ValidationResult.accept_with(**enrichment) if enrichment else ValidationResult.accept()

    async def _run_complete_broadcast(self, hook_name: str, result: Any) -> None:
        await _broadcast_reraise_first(
            self.children, lambda c: getattr(c, hook_name)(result), "Post-operation hook %s failed on child %s", hook_name
        )

    for _h in _VALIDATE_HOOKS:
        locals()[_h] = _bind_hook(_h, is_validate=True)
    for _h in _COMPLETE_HOOKS:
        locals()[_h] = _bind_hook(_h, is_validate=False)
    del _h

    async def _pipeline_memory_reviews(self, hook_name: str, ctx: Any, items_attr: str) -> list[MemoryReview] | None:
        surviving_items = list(getattr(ctx, items_attr))
        final_reviews = [MemoryReview() for _ in surviving_items]
        surviving_indices = list(range(len(surviving_items)))
        any_modified = False

        for child in self.children:
            if (raw_reviews := await getattr(child, hook_name)(dataclasses.replace(ctx, **{items_attr: surviving_items}))) is None:
                continue
            resolved = resolve_reviews(raw_reviews, len(surviving_items), hook_name)
            any_modified = True
            next_indices, next_items = [], []
            for orig_idx, item, review in zip(surviving_indices, surviving_items, resolved, strict=True):
                if not review.keep:
                    final_reviews[orig_idx] = MemoryReview(keep=False, tags=None)
                    continue
                if review.tags is not None:
                    new_tags = list(review.tags)
                    final_reviews[orig_idx] = MemoryReview(keep=True, tags=new_tags)
                    item = dataclasses.replace(item, tags=new_tags)
                next_indices.append(orig_idx)
                next_items.append(item)
            surviving_indices, surviving_items = next_indices, next_items

        return final_reviews if any_modified else None

    async def filter_retain_facts(self, ctx: RetainFactsContext) -> list[MemoryReview] | None:
        return await self._pipeline_memory_reviews("filter_retain_facts", ctx, "facts")

    async def filter_consolidation_actions(self, ctx: ConsolidationActionsContext) -> list[MemoryReview] | None:
        return await self._pipeline_memory_reviews("filter_consolidation_actions", ctx, "actions")

    async def _resolve_scoped_bank_ids(self, bank_ids: list[str]) -> list[str]:
        if not bank_ids or self._context is None:
            return list(bank_ids)
        try:
            engine = self._context.get_memory_engine()
        except RuntimeError:
            return list(bank_ids)
        get_backend = getattr(engine, "_get_backend", None)
        if get_backend is None or (backend := await get_backend()) is None:
            return list(bank_ids)
        from hindsight_api.engine import bank_aliases

        return await bank_aliases.resolve_many(backend, bank_ids)

    async def _filter_bank_list_with_scopes(self, scope_hook: str, filter_hook: str, ctx: Any) -> BankListResult:
        current_banks = list(ctx.banks)
        for child in self.children:
            if _child_implements_hook(child, scope_hook):
                scope = await getattr(child, scope_hook)(ctx.request_context)
                if scope is not None and scope.bank_ids is not None:
                    allowed = set(await self._resolve_scoped_bank_ids(scope.bank_ids)) | set(scope.bank_ids)
                    current_banks = [
                        b for b in current_banks
                        if b.get("bank_id") in allowed
                        or any(a in allowed for a in (*(b.get("aliases") or ()), *(b.get("matched_aliases") or ())))
                    ]
            if _child_implements_hook(child, filter_hook):
                current_banks = list((await getattr(child, filter_hook)(dataclasses.replace(ctx, banks=current_banks))).banks)
        return BankListResult(banks=current_banks)

    async def filter_bank_list(self, ctx: BankListContext) -> BankListResult:
        return await self._filter_bank_list_with_scopes("bank_list_scope", "filter_bank_list", ctx)

    async def filter_knowledge_bank_list(self, ctx: KnowledgeBankListContext) -> BankListResult:
        return await self._filter_bank_list_with_scopes("knowledge_bank_list_scope", "filter_knowledge_bank_list", ctx)

    async def filter_mcp_tools(self, bank_id: str, request_context: "RequestContext", tools: frozenset[str]) -> frozenset[str]:
        for child in self.children:
            tools = await child.filter_mcp_tools(bank_id, request_context, tools)
        return tools

    async def _merge_bank_list_scope(
        self, scope_hook: str, filter_hook: str, request_context: "RequestContext"
    ) -> BankListScope | None:
        scopes: list[BankListScope] = []
        for child in self.children:
            if not (_child_implements_hook(child, scope_hook) or _child_implements_hook(child, filter_hook)):
                continue
            if (scope := await getattr(child, scope_hook)(request_context)) is None:
                return None
            scopes.append(scope)

        explicit_sets = [s.bank_ids for s in scopes if s.bank_ids is not None]
        if not explicit_sets:
            return BankListScope(bank_ids=None)
        if len(explicit_sets) == 1:
            return BankListScope(bank_ids=list(dict.fromkeys(explicit_sets[0])))

        resolved_sets = [await self._resolve_scoped_bank_ids(ids) for ids in explicit_sets]
        allowed = list(dict.fromkeys(resolved_sets[0]))
        for other in resolved_sets[1:]:
            other_set = set(other)
            allowed = [bid for bid in allowed if bid in other_set]
        return BankListScope(bank_ids=allowed)

    async def bank_list_scope(self, request_context: "RequestContext") -> BankListScope | None:
        return await self._merge_bank_list_scope("bank_list_scope", "filter_bank_list", request_context)

    async def knowledge_bank_list_scope(self, request_context: "RequestContext") -> BankListScope | None:
        return await self._merge_bank_list_scope("knowledge_bank_list_scope", "filter_knowledge_bank_list", request_context)

    async def resolve_tag_scope(self, ctx: TagScopeContext) -> list[Any] | None:
        merged = [g for child in self.children if (groups := await child.resolve_tag_scope(ctx)) for g in groups]
        return merged or None

    async def resolve_write_tag_scope(self, ctx: TagScopeContext) -> list[str] | None:
        scopes = [list(p) for child in self.children if (p := await child.resolve_write_tag_scope(ctx)) is not None]
        return None if not scopes else (scopes[0] if len(scopes) == 1 else _intersect_write_tag_patterns(scopes))


class CompositeMemoryDefense(_CompositeLifecycleMixin[MemoryDefenseExtension], MemoryDefenseExtension):
    """Composes multiple MemoryDefenseExtension instances: short-circuit BLOCK, chain REDACT content."""

    _child_base_cls = MemoryDefenseExtension

    async def screen(
        self, *, policy: DefensePolicy, bank_id: str, document_id: str | None, content: str, tags: list[str]
    ) -> DefenseDecision:
        current_content, redacted, last_detector = content, False, None
        matched_types: list[str] = []
        hits: list[dict[Any, Any]] = []
        messages: list[str] = []

        for child in self.children:
            d = await child.screen(policy=policy, bank_id=bank_id, document_id=document_id, content=current_content, tags=tags)
            matched_types.extend(t for t in d.matched_types if t not in matched_types)
            if d.hits:
                hits.extend(d.hits)
            if d.action is DefenseAction.BLOCK:
                return DefenseDecision(
                    action=DefenseAction.BLOCK, detector=d.detector, message=d.message,
                    redacted_content=d.redacted_content, matched_types=matched_types, hits=hits,
                )
            if d.action is DefenseAction.REDACT:
                redacted = True
                if d.redacted_content is not None:
                    current_content = d.redacted_content
                if d.detector:
                    last_detector = d.detector
                if d.message:
                    messages.append(d.message)

        if redacted:
            return DefenseDecision(
                action=DefenseAction.REDACT, detector=last_detector, message="; ".join(messages),
                redacted_content=current_content, matched_types=matched_types, hits=hits,
            )
        return DefenseDecision(action=DefenseAction.ALLOW, matched_types=matched_types, hits=hits)


class CompositeLLMRequestExtension(_CompositeLifecycleMixin[LLMRequestExtension], LLMRequestExtension):
    """Composes multiple LLMRequestExtension instances by merging returned overrides."""

    _child_base_cls = LLMRequestExtension

    async def resolve(self, target: LLMRequestTarget) -> LLMRequestOverrides | None:
        merged_llm, merged_api_key, merged_headers, any_override = None, None, {}, False
        for child in self.children:
            if (override := await child.resolve(target)) is None:
                continue
            any_override = True
            if override.llm is not None:
                merged_llm = override.llm
            if override.api_key is not None:
                merged_api_key = override.api_key
            if override.headers:
                merged_headers.update(override.headers)
        return LLMRequestOverrides(llm=merged_llm, api_key=merged_api_key, headers=merged_headers) if any_override else None


class CompositeModelCallExtension(_CompositeLifecycleMixin[ModelCallExtension], ModelCallExtension):
    """Fans out ModelCall and OperationRun telemetry synchronously to all child extensions."""

    _child_base_cls = ModelCallExtension

    def _fanout(self, method_name: str, payload: Any) -> None:
        for child in self.children:
            try:
                getattr(child, method_name)(payload)
            except Exception:
                logger.debug("ModelCallExtension.%s failed in %s", method_name, type(child).__name__, exc_info=True)

    def record(self, call: ModelCall) -> None:
        self._fanout("record", call)

    def record_operation(self, run: OperationRun) -> None:
        self._fanout("record_operation", run)
