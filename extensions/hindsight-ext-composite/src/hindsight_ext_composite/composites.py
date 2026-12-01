"""Composite extension wrappers for Hindsight's 6 composable extension points."""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Awaitable, Callable, Sequence
from fnmatch import fnmatchcase
from typing import TYPE_CHECKING, Any, TypeVar

from fastapi import APIRouter
from hindsight_api.extensions.base import Extension
from hindsight_api.extensions.http import HttpExtension
from hindsight_api.extensions.llm_request import (
    LLMRequestExtension,
    LLMRequestOverrides,
    LLMRequestTarget,
)
from hindsight_api.extensions.loader import resolve_class_path
from hindsight_api.extensions.mcp import MCPExtension
from hindsight_api.extensions.memory_defense import (
    DefenseAction,
    DefenseDecision,
    DefensePolicy,
    MemoryDefenseExtension,
)
from hindsight_api.extensions.model_call import (
    ModelCall,
    ModelCallExtension,
    OperationRun,
)
from hindsight_api.extensions.operation_validator import (
    BankListContext,
    BankListResult,
    BankListScope,
    ConsolidationActionsContext,
    KnowledgeBankListContext,
    MemoryReview,
    OperationValidatorExtension,
    RetainFactsContext,
    TagScopeContext,
    ValidationResult,
    resolve_reviews,
)

if TYPE_CHECKING:
    from fastmcp import FastMCP
    from hindsight_api import MemoryEngine
    from hindsight_api.extensions.context import ExtensionContext
    from hindsight_api.models import RequestContext

logger = logging.getLogger(__name__)

TExt = TypeVar("TExt", bound=Extension)


def _child_subconfig(config: dict[str, str], index: int) -> dict[str, str]:
    """Extract optional per-child config (`HINDSIGHT_API_<TYPE>_TARGET_<IDX>_*`)."""
    prefix = f"target_{index}_"
    return {key[len(prefix) :]: value for key, value in config.items() if key.startswith(prefix)}


def _resolve_children(
    config: dict[str, str],
    base_class: type[TExt],
    children: Sequence[TExt] | None,
) -> list[TExt]:
    """Resolve child extensions either from explicit test instances or `config['targets']`."""
    if children is not None:
        return list(children)

    raw_targets = config.get("targets", "")
    targets = [item.strip() for item in raw_targets.split(",") if item.strip()]
    if not targets:
        raise ValueError(
            f"Composite extension for {base_class.__name__} requires non-empty 'targets' configuration"
        )

    resolved: list[TExt] = []
    for idx, target_path in enumerate(targets):
        ext_cls = resolve_class_path(target_path, base_class)
        resolved.append(ext_cls(_child_subconfig(config, idx)))
    return resolved


class _CompositeLifecycleMixin:
    """Shared context and lifecycle forwarding for all composite extensions."""

    children: list[Any]

    def set_context(self, context: "ExtensionContext") -> None:
        super().set_context(context)  # type: ignore[misc]
        for child in self.children:
            child.set_context(context)

    @classmethod
    def alembic_version_locations(cls) -> list[str]:
        # Composable extensions self-manage isolated migrations in on_startup().
        return []

    async def on_startup(self) -> None:
        for child in self.children:
            await child.on_startup()

    async def on_shutdown(self) -> None:
        first_error: BaseException | None = None
        for child in self.children:
            try:
                await child.on_shutdown()
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
                logger.exception("Error shutting down child extension %s", type(child).__name__)
        if first_error is not None:
            raise first_error


def _iter_router_routes(router: Any, prefix: str = "") -> Sequence[tuple[str, list[str]]]:
    """Flatten direct and nested (`include_router`) FastAPI routes into ``(path, methods)`` pairs."""
    collected: list[tuple[str, list[str]]] = []
    for route in router.routes:
        if hasattr(route, "original_router") and hasattr(route, "include_context"):
            inc_prefix = prefix + (getattr(route.include_context, "prefix", "") or "")
            collected.extend(_iter_router_routes(route.original_router, inc_prefix))
            continue
        path = prefix + str(getattr(route, "path", ""))
        methods = getattr(route, "methods", None)
        method_keys = sorted(str(m).upper() for m in methods) if methods else ["WS"]
        collected.append((path, method_keys))
    return collected


def _apply_unknown_params_routes_recursive(router: Any) -> None:
    """Apply UnknownParamsRoute recursively so included child routers keep header & alias handling."""
    from hindsight_api.api.unknown_params import use_unknown_params_routes

    use_unknown_params_routes(router)
    for route in router.routes:
        if hasattr(route, "original_router"):
            _apply_unknown_params_routes_recursive(route.original_router)


class CompositeHttpExtension(_CompositeLifecycleMixin, HttpExtension):
    """Composes multiple HttpExtension instances with fail-fast route collision checks."""

    def __init__(
        self,
        config: dict[str, str] | None = None,
        *,
        children: Sequence[HttpExtension] | None = None,
    ) -> None:
        cfg = dict(config or {})
        super().__init__(cfg)
        self.children = _resolve_children(cfg, HttpExtension, children)

    def _build_combined_router(
        self,
        memory: "MemoryEngine",
        getter_name: str,
    ) -> tuple[APIRouter, int]:
        if self._context is None and memory is not None:
            ext_ctx = getattr(memory, "_ext_ctx", None)
            if ext_ctx is not None:
                self.set_context(ext_ctx)

        combined = APIRouter()
        seen: dict[tuple[str, str], str] = {}
        route_count = 0

        for child in self.children:
            sub_router = getattr(child, getter_name)(memory)
            if sub_router is None:
                continue
            child_name = type(child).__name__
            for path, method_keys in _iter_router_routes(sub_router):
                for method in method_keys:
                    key = (method, path)
                    if key in seen:
                        raise ValueError(
                            f"Duplicate HTTP route ({method}, {path!r}) registered by "
                            f"{child_name} (already registered by {seen[key]})"
                        )
                    seen[key] = child_name
                route_count += 1
            combined.include_router(sub_router)

        _apply_unknown_params_routes_recursive(combined)
        return combined, route_count

    def get_router(self, memory: "MemoryEngine") -> APIRouter:
        combined, _ = self._build_combined_router(memory, "get_router")
        return combined

    def get_root_router(self, memory: "MemoryEngine") -> APIRouter | None:
        combined, route_count = self._build_combined_router(memory, "get_root_router")
        return combined if route_count > 0 else None


def _extract_mcp_tool_names(mcp: Any) -> set[str]:
    """Read existing tool names from FastMCP 2.x, FastMCP 3.x, or minimal test fakes."""
    if hasattr(mcp, "_tool_manager") and hasattr(mcp._tool_manager, "_tools"):
        return set(mcp._tool_manager._tools.keys())
    if hasattr(mcp, "_local_provider") and hasattr(mcp._local_provider, "_components"):
        names: set[str] = set()
        for key in mcp._local_provider._components:
            if isinstance(key, str) and key.startswith("tool:"):
                names.add(key.split(":", 1)[1].split("@", 1)[0])
        return names
    for attr in ("tools", "_tools"):
        mapping = getattr(mcp, attr, None)
        if isinstance(mapping, dict):
            return set(mapping.keys())
    return set()


def _resolve_tool_name(tool_obj: Any) -> str | None:
    return (
        getattr(tool_obj, "name", None)
        or getattr(tool_obj, "__name__", None)
        or getattr(getattr(tool_obj, "fn", None), "__name__", None)
    )


class _MCPCollisionGuard:
    """Transparent proxy over FastMCP that rejects colliding tool names fail-fast."""

    def __init__(self, mcp: Any, seen: dict[str, str], owner: str) -> None:
        self._mcp = mcp
        self._seen = seen
        self._owner = owner

    def _claim(self, tool_name: str) -> None:
        if tool_name in self._seen:
            raise ValueError(
                f"Duplicate MCP tool {tool_name!r} registered by "
                f"{self._owner} (already registered by {self._seen[tool_name]})"
            )
        self._seen[tool_name] = self._owner

    def add_tool(self, tool: Any, *args: Any, **kwargs: Any) -> Any:
        name = kwargs.get("name") or _resolve_tool_name(tool)
        if name:
            self._claim(str(name))
        return self._mcp.add_tool(tool, *args, **kwargs)

    def tool(self, *args: Any, **kwargs: Any) -> Any:
        # Handle both direct `mcp.tool(fn, ...)` calls and `@mcp.tool(...)` decorator factories.
        if args and callable(args[0]):
            fn = args[0]
            tool_name = str(kwargs.get("name") or fn.__name__)
            self._claim(tool_name)
            return self._mcp.tool(*args, **kwargs)

        explicit_name = kwargs.get("name")
        if explicit_name is None and args and isinstance(args[0], str):
            explicit_name = args[0]

        decorator = self._mcp.tool(*args, **kwargs)
        if not callable(decorator):  # pragma: no cover - defensive fallback
            return decorator

        def _guarded_decorator(fn: Callable[..., Any]) -> Any:
            tool_name = str(explicit_name or fn.__name__)
            self._claim(tool_name)
            return decorator(fn)

        return _guarded_decorator

    def __getattr__(self, item: str) -> Any:
        return getattr(self._mcp, item)


class CompositeMCPExtension(_CompositeLifecycleMixin, MCPExtension):
    """Composes multiple MCPExtension instances with fail-fast tool name collision checks."""

    def __init__(
        self,
        config: dict[str, str] | None = None,
        *,
        children: Sequence[MCPExtension] | None = None,
    ) -> None:
        cfg = dict(config or {})
        super().__init__(cfg)
        self.children = _resolve_children(cfg, MCPExtension, children)

    def register_tools(self, mcp: "FastMCP", memory: "MemoryEngine") -> None:
        seen: dict[str, str] = {name: "<existing>" for name in _extract_mcp_tool_names(mcp)}
        for child in self.children:
            owner = type(child).__name__
            before = _extract_mcp_tool_names(mcp)
            guard = _MCPCollisionGuard(mcp, seen, owner)
            child.register_tools(guard, memory)
            after = _extract_mcp_tool_names(mcp)
            for name in after - before:
                seen.setdefault(name, owner)


_ENRICHMENT_FIELDS = ("contents", "tags", "tags_match", "tag_groups")

_VALIDATE_HOOKS: tuple[str, ...] = (
    "precheck",
    "validate_retain",
    "validate_recall",
    "validate_reflect",
    "validate_consolidate",
    "validate_mental_model_get",
    "validate_mental_model_refresh",
    "validate_mental_model_candidate",
    "validate_memory_update",
    "validate_bank_read",
    "validate_bank_write",
    "validate_create_bank",
    "validate_import",
    "validate_knowledge_bank_read",
    "validate_knowledge_bank_write",
    "validate_create_knowledge_bank",
)

_COMPLETE_HOOKS: tuple[str, ...] = (
    "on_retain_complete",
    "on_recall_complete",
    "on_reflect_complete",
    "on_consolidate_complete",
    "on_file_convert_complete",
    "on_mental_model_get_complete",
    "on_mental_model_refresh_complete",
    "on_memory_update_complete",
    "on_knowledge_bank_search_complete",
    "on_knowledge_bank_ingest_complete",
    "on_knowledge_bank_delete_complete",
)


def _make_validate_hook(hook_name: str) -> Callable[[Any, Any], Awaitable[ValidationResult]]:
    async def _hook(self: "CompositeOperationValidator", ctx: Any) -> ValidationResult:
        return await self._run_validate_chain(hook_name, ctx)

    _hook.__name__ = hook_name
    _hook.__qualname__ = f"CompositeOperationValidator.{hook_name}"
    return _hook


def _make_complete_hook(hook_name: str) -> Callable[[Any, Any], Awaitable[None]]:
    async def _hook(self: "CompositeOperationValidator", result: Any) -> None:
        await self._run_complete_broadcast(hook_name, result)

    _hook.__name__ = hook_name
    _hook.__qualname__ = f"CompositeOperationValidator.{hook_name}"
    return _hook


_GLOB_META = frozenset("*?[")


def _is_pattern_subset(candidate: str, container: str) -> bool:
    """Conservative subset check: True only if every tag matched by `candidate` also matches `container`."""
    if candidate == container or container == "*":
        return True
    if not any(ch in _GLOB_META for ch in candidate):
        return fnmatchcase(candidate, container)
    if (
        candidate.endswith("*")
        and container.endswith("*")
        and not any(ch in _GLOB_META for ch in candidate[:-1])
        and not any(ch in _GLOB_META for ch in container[:-1])
    ):
        return candidate[:-1].startswith(container[:-1])
    return False


def _intersect_write_tag_patterns(pattern_lists: list[list[str]]) -> list[str]:
    """Intersect multiple fnmatch tag-pattern allowlists conservatively without over-permitting."""
    current = list(dict.fromkeys(pattern_lists[0]))
    for other_raw in pattern_lists[1:]:
        other = list(dict.fromkeys(other_raw))
        narrowed: list[str] = []
        for pat in current:
            if any(_is_pattern_subset(pat, other_pat) for other_pat in other) and pat not in narrowed:
                narrowed.append(pat)
        for other_pat in other:
            if any(_is_pattern_subset(other_pat, pat) for pat in current) and other_pat not in narrowed:
                narrowed.append(other_pat)
        current = narrowed
    return current


def _child_implements_hook(child: Any, hook_name: str) -> bool:
    impl = getattr(type(child), hook_name, None)
    base_impl = getattr(OperationValidatorExtension, hook_name, None)
    return impl is not None and impl is not base_impl


class CompositeOperationValidator(_CompositeLifecycleMixin, OperationValidatorExtension):
    """Composes multiple OperationValidatorExtension instances across validation, broadcast, and filter hooks."""

    def __init__(
        self,
        config: dict[str, str] | None = None,
        *,
        children: Sequence[OperationValidatorExtension] | None = None,
    ) -> None:
        cfg = dict(config or {})
        super().__init__(cfg)
        self.children = _resolve_children(cfg, OperationValidatorExtension, children)

    async def _run_validate_chain(self, hook_name: str, ctx: Any) -> ValidationResult:
        ctx_fields = {f.name for f in dataclasses.fields(ctx)} if dataclasses.is_dataclass(ctx) else set()
        enrichment: dict[str, Any] = {}
        current_ctx = ctx

        for child in self.children:
            result = await getattr(child, hook_name)(current_ctx)
            if not result.allowed:
                return result
            ctx_updates: dict[str, Any] = {}
            for field_name in _ENRICHMENT_FIELDS:
                val = getattr(result, field_name, None)
                if val is not None:
                    enrichment[field_name] = val
                    if field_name in ctx_fields:
                        ctx_updates[field_name] = val
            if ctx_updates:
                current_ctx = dataclasses.replace(current_ctx, **ctx_updates)

        if enrichment:
            return ValidationResult.accept_with(**enrichment)
        return ValidationResult.accept()

    async def _run_complete_broadcast(self, hook_name: str, result: Any) -> None:
        first_error: BaseException | None = None
        for child in self.children:
            try:
                await getattr(child, hook_name)(result)
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
                logger.exception(
                    "Post-operation hook %s failed on child %s",
                    hook_name,
                    type(child).__name__,
                )
        if first_error is not None:
            raise first_error

    # Populate concrete `async def` methods in the class namespace before ABCMeta builds the class
    # so ABC checks, `inspect.iscoroutinefunction`, and upstream validator instrumentation all recognize them.
    for _hook_name in _VALIDATE_HOOKS:
        locals()[_hook_name] = _make_validate_hook(_hook_name)
    for _hook_name in _COMPLETE_HOOKS:
        locals()[_hook_name] = _make_complete_hook(_hook_name)
    del _hook_name

    async def _pipeline_memory_reviews(
        self,
        hook_name: str,
        ctx: Any,
        items_attr: str,
    ) -> list[MemoryReview] | None:
        original_items = list(getattr(ctx, items_attr))
        count = len(original_items)
        final_reviews = [MemoryReview() for _ in range(count)]
        surviving_indices = list(range(count))
        surviving_items = list(original_items)
        any_modified = False

        for child in self.children:
            child_ctx = dataclasses.replace(ctx, **{items_attr: surviving_items})
            raw_reviews = await getattr(child, hook_name)(child_ctx)
            if raw_reviews is None:
                continue
            resolved = resolve_reviews(raw_reviews, len(surviving_items), hook_name)
            any_modified = True
            next_indices: list[int] = []
            next_items: list[Any] = []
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
            surviving_indices = next_indices
            surviving_items = next_items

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
        if get_backend is None:
            return list(bank_ids)
        backend = await get_backend()
        if backend is None:
            return list(bank_ids)
        from hindsight_api.engine import bank_aliases

        return await bank_aliases.resolve_many(backend, bank_ids)

    async def _filter_bank_list_with_scopes(
        self,
        scope_hook: str,
        filter_hook: str,
        ctx: Any,
    ) -> BankListResult:
        current_banks = list(ctx.banks)
        for child in self.children:
            if _child_implements_hook(child, scope_hook):
                scope = await getattr(child, scope_hook)(ctx.request_context)
                if scope is not None and scope.bank_ids is not None:
                    resolved_ids = await self._resolve_scoped_bank_ids(scope.bank_ids)
                    allowed = set(resolved_ids) | set(scope.bank_ids)
                    current_banks = [
                        bank
                        for bank in current_banks
                        if bank.get("bank_id") in allowed
                        or any(
                            alias in allowed
                            for alias in (*(bank.get("aliases") or ()), *(bank.get("matched_aliases") or ()))
                        )
                    ]
            if _child_implements_hook(child, filter_hook):
                res = await getattr(child, filter_hook)(dataclasses.replace(ctx, banks=current_banks))
                current_banks = list(res.banks)
        return BankListResult(banks=current_banks)

    async def filter_bank_list(self, ctx: BankListContext) -> BankListResult:
        return await self._filter_bank_list_with_scopes("bank_list_scope", "filter_bank_list", ctx)

    async def filter_knowledge_bank_list(self, ctx: KnowledgeBankListContext) -> BankListResult:
        return await self._filter_bank_list_with_scopes(
            "knowledge_bank_list_scope",
            "filter_knowledge_bank_list",
            ctx,
        )

    async def filter_mcp_tools(
        self,
        bank_id: str,
        request_context: "RequestContext",
        tools: frozenset[str],
    ) -> frozenset[str]:
        current = tools
        for child in self.children:
            current = await child.filter_mcp_tools(bank_id, request_context, current)
        return current

    async def _merge_bank_list_scope(
        self,
        scope_hook: str,
        filter_hook: str,
        request_context: "RequestContext",
    ) -> BankListScope | None:
        scopes: list[BankListScope] = []
        for child in self.children:
            has_scope = _child_implements_hook(child, scope_hook)
            has_filter = _child_implements_hook(child, filter_hook)
            if not has_scope and not has_filter:
                # Siblings that neither scope nor filter impose no restriction on bank lists.
                continue
            scope = await getattr(child, scope_hook)(request_context)
            if scope is None:
                return None
            scopes.append(scope)

        explicit_sets = [scope.bank_ids for scope in scopes if scope.bank_ids is not None]
        if not explicit_sets:
            return BankListScope(bank_ids=None)
        if len(explicit_sets) == 1:
            return BankListScope(bank_ids=list(dict.fromkeys(explicit_sets[0])))

        resolved_sets = [await self._resolve_scoped_bank_ids(bank_ids) for bank_ids in explicit_sets]
        allowed = list(dict.fromkeys(resolved_sets[0]))
        for other in resolved_sets[1:]:
            other_set = set(other)
            allowed = [bid for bid in allowed if bid in other_set]
        return BankListScope(bank_ids=allowed)

    async def bank_list_scope(self, request_context: "RequestContext") -> BankListScope | None:
        return await self._merge_bank_list_scope("bank_list_scope", "filter_bank_list", request_context)

    async def knowledge_bank_list_scope(self, request_context: "RequestContext") -> BankListScope | None:
        return await self._merge_bank_list_scope(
            "knowledge_bank_list_scope",
            "filter_knowledge_bank_list",
            request_context,
        )

    async def resolve_tag_scope(self, ctx: TagScopeContext) -> list[Any] | None:
        merged: list[Any] = []
        for child in self.children:
            groups = await child.resolve_tag_scope(ctx)
            if groups:
                merged.extend(groups)
        return merged or None

    async def resolve_write_tag_scope(self, ctx: TagScopeContext) -> list[str] | None:
        scopes: list[list[str]] = []
        for child in self.children:
            patterns = await child.resolve_write_tag_scope(ctx)
            if patterns is not None:
                scopes.append(list(patterns))
        if not scopes:
            return None
        if len(scopes) == 1:
            return scopes[0]
        return _intersect_write_tag_patterns(scopes)


class CompositeMemoryDefense(_CompositeLifecycleMixin, MemoryDefenseExtension):
    """Composes multiple MemoryDefenseExtension instances: short-circuit BLOCK, chain REDACT content."""

    def __init__(
        self,
        config: dict[str, str] | None = None,
        *,
        children: Sequence[MemoryDefenseExtension] | None = None,
    ) -> None:
        cfg = dict(config or {})
        super().__init__(cfg)
        self.children = _resolve_children(cfg, MemoryDefenseExtension, children)

    async def screen(
        self,
        *,
        policy: DefensePolicy,
        bank_id: str,
        document_id: str | None,
        content: str,
        tags: list[str],
    ) -> DefenseDecision:
        current_content = content
        matched_types: list[str] = []
        hits: list[dict[Any, Any]] = []
        redacted = False
        last_detector: str | None = None
        messages: list[str] = []

        for child in self.children:
            decision = await child.screen(
                policy=policy,
                bank_id=bank_id,
                document_id=document_id,
                content=current_content,
                tags=tags,
            )
            for item_type in decision.matched_types:
                if item_type not in matched_types:
                    matched_types.append(item_type)
            if decision.hits:
                hits.extend(decision.hits)

            if decision.action is DefenseAction.BLOCK:
                return DefenseDecision(
                    action=DefenseAction.BLOCK,
                    detector=decision.detector,
                    message=decision.message,
                    redacted_content=decision.redacted_content,
                    matched_types=matched_types,
                    hits=hits,
                )

            if decision.action is DefenseAction.REDACT:
                redacted = True
                if decision.redacted_content is not None:
                    current_content = decision.redacted_content
                if decision.detector:
                    last_detector = decision.detector
                if decision.message:
                    messages.append(decision.message)

        if redacted:
            return DefenseDecision(
                action=DefenseAction.REDACT,
                detector=last_detector,
                message="; ".join(messages),
                redacted_content=current_content,
                matched_types=matched_types,
                hits=hits,
            )

        return DefenseDecision(
            action=DefenseAction.ALLOW,
            matched_types=matched_types,
            hits=hits,
        )


class CompositeLLMRequestExtension(_CompositeLifecycleMixin, LLMRequestExtension):
    """Composes multiple LLMRequestExtension instances by merging returned overrides."""

    def __init__(
        self,
        config: dict[str, str] | None = None,
        *,
        children: Sequence[LLMRequestExtension] | None = None,
    ) -> None:
        cfg = dict(config or {})
        super().__init__(cfg)
        self.children = _resolve_children(cfg, LLMRequestExtension, children)

    async def resolve(self, target: LLMRequestTarget) -> LLMRequestOverrides | None:
        merged_llm = None
        merged_api_key: str | None = None
        merged_headers: dict[str, str] = {}
        any_override = False

        for child in self.children:
            override = await child.resolve(target)
            if override is None:
                continue
            any_override = True
            if override.llm is not None:
                merged_llm = override.llm
            if override.api_key is not None:
                merged_api_key = override.api_key
            if override.headers:
                merged_headers.update(override.headers)

        if not any_override:
            return None
        return LLMRequestOverrides(
            llm=merged_llm,
            api_key=merged_api_key,
            headers=merged_headers,
        )


class CompositeModelCallExtension(_CompositeLifecycleMixin, ModelCallExtension):
    """Fans out ModelCall and OperationRun telemetry synchronously to all child extensions."""

    def __init__(
        self,
        config: dict[str, str] | None = None,
        *,
        children: Sequence[ModelCallExtension] | None = None,
    ) -> None:
        cfg = dict(config or {})
        super().__init__(cfg)
        self.children = _resolve_children(cfg, ModelCallExtension, children)

    def record(self, call: ModelCall) -> None:
        for child in self.children:
            try:
                child.record(call)
            except Exception:
                logger.debug("ModelCallExtension.record failed in %s", type(child).__name__, exc_info=True)

    def record_operation(self, run: OperationRun) -> None:
        for child in self.children:
            try:
                child.record_operation(run)
            except Exception:
                logger.debug(
                    "ModelCallExtension.record_operation failed in %s",
                    type(child).__name__,
                    exc_info=True,
                )
