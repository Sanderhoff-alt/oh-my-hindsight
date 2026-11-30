"""Unit tests for all 6 composite wrappers, lifecycle forwarding, and hook parity."""

from __future__ import annotations

import inspect

import pytest
from fastapi import APIRouter
from fastapi.testclient import TestClient
from fastmcp import FastMCP
from hindsight_api.config import LLMMemberConfig
from hindsight_api.extensions import (
    BankListContext,
    BankListResult,
    BankListScope,
    ConsolidationActionsContext,
    DefenseAction,
    DefenseDecision,
    DefensePolicy,
    ExtensionContext,
    HttpExtension,
    LLMRequestExtension,
    LLMRequestOverrides,
    LLMRequestRefused,
    LLMRequestTarget,
    MCPExtension,
    MemoryDefenseExtension,
    MemoryReview,
    ModelCall,
    ModelCallExtension,
    OperationRun,
    OperationValidatorExtension,
    RecallContext,
    ReflectContext,
    RetainContext,
    RetainFactsContext,
    RetainResult,
    ReviewedConsolidationAction,
    ReviewedFact,
    TagScopeContext,
    ValidationResult,
)
from hindsight_api.extensions.loader import collect_alembic_version_locations, load_extension
from hindsight_api.extensions.validator_instrumentation import (
    _HOOK_PREFIXES,
    instrument_operation_validator,
)
from hindsight_api.models import RequestContext

from hindsight_ext_composite import (
    CompositeHttpExtension,
    CompositeLLMRequestExtension,
    CompositeMCPExtension,
    CompositeMemoryDefense,
    CompositeModelCallExtension,
    CompositeOperationValidator,
)


class _DummyContext(ExtensionContext):
    async def run_migration(self, schema: str) -> None:
        return None

    def get_memory_engine(self):  # type: ignore[override]
        return object()


def _req_ctx() -> RequestContext:
    return RequestContext(tenant_id="tenant-1", api_key_id="key-1")


# ---------------------------------------------------------------------------
# Http / target loading helpers
# ---------------------------------------------------------------------------


class _HttpA(HttpExtension):
    def get_router(self, memory) -> APIRouter:
        router = APIRouter(prefix="/a")

        @router.get("/ping")
        async def ping():
            return {"ext": "a", "cfg": self.config.get("label")}

        @router.post("/items")
        async def create_item():
            return {"created": True}

        return router

    def get_root_router(self, memory) -> APIRouter | None:
        router = APIRouter()

        @router.get("/.well-known/a")
        async def well_known():
            return {"ok": "a"}

        return router


class _HttpB(HttpExtension):
    def get_router(self, memory) -> APIRouter:
        router = APIRouter(prefix="/b")

        @router.get("/ping")
        async def ping():
            return {"ext": "b", "cfg": self.config.get("label")}

        # Same path /a/items as _HttpA POST, but GET -> must NOT collide.
        return router


class _HttpCollision(HttpExtension):
    def get_router(self, memory) -> APIRouter:
        router = APIRouter(prefix="/a")

        @router.get("/ping")
        async def ping():
            return {"ext": "collision"}

        return router


class _HttpRootCollision(HttpExtension):
    def get_router(self, memory) -> APIRouter:
        return APIRouter()

    def get_root_router(self, memory) -> APIRouter | None:
        router = APIRouter()

        @router.get("/.well-known/a")
        async def dup():
            return {"dup": True}

        return router


class _HttpNoRoot(HttpExtension):
    def get_router(self, memory) -> APIRouter:
        return APIRouter()


def test_composite_http_sequential_and_subconfig(monkeypatch: pytest.MonkeyPatch) -> None:
    from fastapi import FastAPI

    monkeypatch.setenv("HINDSIGHT_API_HTTP_EXTENSION", "hindsight_ext_composite:CompositeHttpExtension")
    monkeypatch.setenv(
        "HINDSIGHT_API_HTTP_TARGETS",
        f"{__name__}:_HttpA, {__name__}:_HttpB",
    )
    monkeypatch.setenv("HINDSIGHT_API_HTTP_TARGET_0_LABEL", "alpha")
    monkeypatch.setenv("HINDSIGHT_API_HTTP_TARGET_1_LABEL", "beta")

    loaded = load_extension("HTTP", HttpExtension)
    assert isinstance(loaded, CompositeHttpExtension)

    app = FastAPI()
    app.include_router(loaded.get_router(None), prefix="/ext")
    root = loaded.get_root_router(None)
    assert root is not None
    app.include_router(root)

    client = TestClient(app)
    assert client.get("/ext/a/ping").json() == {"ext": "a", "cfg": "alpha"}
    assert client.get("/ext/b/ping").json() == {"ext": "b", "cfg": "beta"}
    assert client.get("/.well-known/a").json() == {"ok": "a"}


def test_composite_http_empty_root_router_returns_none() -> None:
    comp = CompositeHttpExtension(children=[_HttpNoRoot({}), _HttpNoRoot({})])
    assert comp.get_root_router(None) is None


def test_composite_http_allows_different_methods_same_path() -> None:
    from fastapi import FastAPI

    class _HttpGetSamePath(HttpExtension):
        def get_router(self, memory) -> APIRouter:
            router = APIRouter(prefix="/a")

            @router.get("/items")
            async def list_items():
                return [{"ok": True}]

            return router

    comp = CompositeHttpExtension(children=[_HttpA({}), _HttpGetSamePath({})])
    app = FastAPI()
    app.include_router(comp.get_router(None), prefix="/ext")
    client = TestClient(app)
    assert client.post("/ext/a/items").json() == {"created": True}
    assert client.get("/ext/a/items").json() == [{"ok": True}]


def test_composite_http_duplicate_route_fails_fast() -> None:
    comp = CompositeHttpExtension(children=[_HttpA({}), _HttpCollision({})])
    with pytest.raises(ValueError, match=r"Duplicate HTTP route \(GET, '/a/ping'\)"):
        comp.get_router(None)

    comp_root = CompositeHttpExtension(children=[_HttpA({}), _HttpRootCollision({})])
    with pytest.raises(ValueError, match=r"Duplicate HTTP route \(GET, '/.well-known/a'\)"):
        comp_root.get_root_router(None)

    class _HttpNestedCollision(HttpExtension):
        def get_router(self, memory) -> APIRouter:
            outer = APIRouter(prefix="/a")
            inner = APIRouter()

            @inner.get("/ping")
            async def nested_ping():
                return {"nested": True}

            outer.include_router(inner)
            return outer

    comp_nested = CompositeHttpExtension(children=[_HttpA({}), _HttpNestedCollision({})])
    with pytest.raises(ValueError, match=r"Duplicate HTTP route \(GET, '/a/ping'\)"):
        comp_nested.get_router(None)


def test_composite_requires_non_empty_targets() -> None:
    with pytest.raises(ValueError, match="non-empty 'targets'"):
        CompositeHttpExtension({})


def test_composite_http_preserves_unknown_params_route_and_captures_ext_ctx() -> None:
    from fastapi import FastAPI
    from hindsight_api.api.http import HttpObservabilityMiddleware
    from hindsight_api.api.unknown_params import use_unknown_params_routes

    class _HttpNested(HttpExtension):
        def get_router(self, memory) -> APIRouter:
            outer = APIRouter(prefix="/nested")
            inner = APIRouter()

            @inner.get("/check")
            async def check():
                return {"nested": True}

            outer.include_router(inner)
            return outer

    ctx = _DummyContext()

    class _FakeMemory:
        _ext_ctx = ctx

    comp = CompositeHttpExtension(children=[_HttpA({}), _HttpNested({})])
    router = comp.get_router(_FakeMemory())
    use_unknown_params_routes(router)

    assert comp.context is ctx
    assert comp.children[0].context is ctx

    app = FastAPI()
    app.include_router(router, prefix="/ext")
    app.add_middleware(HttpObservabilityMiddleware)
    client = TestClient(app)

    r1 = client.get("/ext/a/ping?bogus=1")
    assert r1.status_code == 200
    assert r1.headers.get("x-ignored-params") == "bogus"

    r2 = client.get("/ext/nested/check?extra=2")
    assert r2.status_code == 200
    assert r2.headers.get("x-ignored-params") == "extra"


# ---------------------------------------------------------------------------
# MCP composite tests
# ---------------------------------------------------------------------------


class _MCPA(MCPExtension):
    def register_tools(self, mcp: FastMCP, memory) -> None:
        @mcp.tool(output_schema=None)
        async def tool_a(x: str) -> str:
            return f"a:{x}"


class _MCPB(MCPExtension):
    def register_tools(self, mcp: FastMCP, memory) -> None:
        @mcp.tool
        async def tool_b(y: str) -> str:
            return f"b:{y}"


class _MCPDup(MCPExtension):
    def register_tools(self, mcp: FastMCP, memory) -> None:
        @mcp.tool(name="tool_a")
        async def colliding(z: str) -> str:
            return z


def test_composite_mcp_registers_tools_and_fails_on_collision() -> None:
    mcp = FastMCP("test-ok")
    comp = CompositeMCPExtension(children=[_MCPA({}), _MCPB({})])
    comp.register_tools(mcp, None)

    dup_mcp = FastMCP("test-dup")
    dup_comp = CompositeMCPExtension(children=[_MCPA({}), _MCPDup({})])
    with pytest.raises(ValueError, match="Duplicate MCP tool 'tool_a'"):
        dup_comp.register_tools(dup_mcp, None)


# ---------------------------------------------------------------------------
# OperationValidator composite tests
# ---------------------------------------------------------------------------


class _AcceptAllValidator(OperationValidatorExtension):
    def __init__(self, config: dict[str, str] | None = None) -> None:
        super().__init__(config or {})
        self.events: list[str] = []

    async def validate_retain(self, ctx: RetainContext) -> ValidationResult:
        return ValidationResult.accept()

    async def validate_recall(self, ctx: RecallContext) -> ValidationResult:
        return ValidationResult.accept()

    async def validate_reflect(self, ctx: ReflectContext) -> ValidationResult:
        return ValidationResult.accept()


def test_composite_operation_validator_covers_all_upstream_hooks_and_instrumentation() -> None:
    upstream_hooks = {
        name
        for name in dir(OperationValidatorExtension)
        if not name.startswith("_")
        and any(name == p or name.startswith(p) for p in _HOOK_PREFIXES)
        and inspect.iscoroutinefunction(getattr(OperationValidatorExtension, name))
    }
    overridden_hooks = {
        name
        for name in upstream_hooks
        if getattr(CompositeOperationValidator, name) is not getattr(OperationValidatorExtension, name)
        and inspect.iscoroutinefunction(getattr(CompositeOperationValidator, name))
    }
    assert overridden_hooks == upstream_hooks

    comp = CompositeOperationValidator(children=[_AcceptAllValidator()])
    instrumented = instrument_operation_validator(comp)
    assert instrumented is comp
    assert hasattr(comp.validate_retain, "__wrapped__")
    assert hasattr(comp.filter_retain_facts, "__wrapped__")


async def test_composite_operation_validator_short_circuits_on_reject() -> None:
    calls: list[str] = []

    class _V1(_AcceptAllValidator):
        async def validate_retain(self, ctx: RetainContext) -> ValidationResult:
            calls.append("v1")
            return ValidationResult.reject("quota exceeded", status_code=402, retry=True)

    class _V2(_AcceptAllValidator):
        async def validate_retain(self, ctx: RetainContext) -> ValidationResult:
            calls.append("v2")
            return ValidationResult.accept()

    comp = CompositeOperationValidator(children=[_V1(), _V2()])
    ctx = RetainContext(bank_id="b1", contents=[{"content": "hi"}], request_context=_req_ctx())
    res = await comp.validate_retain(ctx)

    assert calls == ["v1"]
    assert res.allowed is False
    assert res.reason == "quota exceeded"
    assert res.status_code == 402
    assert res.retry is True


async def test_composite_operation_validator_enrichment_propagation() -> None:
    seen_contents_in_v2: list[dict] = []
    seen_tags_in_v2: list[str] | None = None

    class _V1(_AcceptAllValidator):
        async def validate_retain(self, ctx: RetainContext) -> ValidationResult:
            enriched = [{**item, "tags": [*item.get("tags", []), "t1"]} for item in ctx.contents]
            return ValidationResult.accept_with(contents=enriched)

        async def validate_recall(self, ctx: RecallContext) -> ValidationResult:
            return ValidationResult.accept_with(tags=["user:a"], tags_match="all")

    class _V2(_AcceptAllValidator):
        async def validate_retain(self, ctx: RetainContext) -> ValidationResult:
            seen_contents_in_v2.extend(ctx.contents)
            enriched = [{**item, "tags": [*item.get("tags", []), "t2"]} for item in ctx.contents]
            return ValidationResult.accept_with(contents=enriched)

        async def validate_recall(self, ctx: RecallContext) -> ValidationResult:
            nonlocal seen_tags_in_v2
            seen_tags_in_v2 = ctx.tags
            return ValidationResult.accept_with(tag_groups=[{"tags": ["user:a"], "match": "all"}])

    comp = CompositeOperationValidator(children=[_V1(), _V2()])

    retain_ctx = RetainContext(bank_id="b1", contents=[{"content": "hello"}], request_context=_req_ctx())
    retain_res = await comp.validate_retain(retain_ctx)
    assert retain_ctx.contents == [{"content": "hello"}]  # caller context stays untouched
    assert seen_contents_in_v2 == [{"content": "hello", "tags": ["t1"]}]
    assert retain_res.allowed is True
    assert retain_res.contents == [{"content": "hello", "tags": ["t1", "t2"]}]

    recall_ctx = RecallContext(bank_id="b1", query="q", request_context=_req_ctx())
    recall_res = await comp.validate_recall(recall_ctx)
    assert seen_tags_in_v2 == ["user:a"]
    assert recall_res.tags == ["user:a"]
    assert recall_res.tags_match == "all"
    assert recall_res.tag_groups == [{"tags": ["user:a"], "match": "all"}]


async def test_composite_operation_validator_broadcasts_on_complete_even_on_error() -> None:
    delivered: list[str] = []

    class _C1(_AcceptAllValidator):
        async def on_retain_complete(self, result: RetainResult) -> None:
            delivered.append("c1")
            raise RuntimeError("boom in c1")

    class _C2(_AcceptAllValidator):
        async def on_retain_complete(self, result: RetainResult) -> None:
            delivered.append("c2")

    comp = CompositeOperationValidator(children=[_C1(), _C2()])
    res = RetainResult(
        bank_id="b1",
        contents=[],
        request_context=_req_ctx(),
        document_id=None,
        fact_type_override=None,
        unit_ids=[],
    )
    with pytest.raises(RuntimeError, match="boom in c1"):
        await comp.on_retain_complete(res)
    assert delivered == ["c1", "c2"]


async def test_composite_operation_validator_filter_and_scope_pipelines() -> None:
    saw_facts_in_v2: list[tuple[str, list[str]]] = []

    class _F1(_AcceptAllValidator):
        async def filter_bank_list(self, ctx: BankListContext) -> BankListResult:
            return BankListResult(banks=[b for b in ctx.banks if b["bank_id"] != "hidden"])

        async def filter_mcp_tools(self, bank_id, request_context, tools: frozenset[str]) -> frozenset[str]:
            return tools - {"delete_bank"}

        async def filter_retain_facts(self, ctx: RetainFactsContext) -> list[MemoryReview]:
            return [
                MemoryReview(keep=True),
                MemoryReview(keep=False),
                MemoryReview(keep=True, tags=["from-v1"]),
            ]

        async def bank_list_scope(self, request_context: RequestContext) -> BankListScope | None:
            return BankListScope(bank_ids=["b1", "b2", "b3"])

        async def resolve_tag_scope(self, ctx: TagScopeContext):
            return [{"tags": ["org:1"]}]

        async def resolve_write_tag_scope(self, ctx: TagScopeContext) -> list[str] | None:
            return ["user:*"]

    class _F2(_AcceptAllValidator):
        async def filter_bank_list(self, ctx: BankListContext) -> BankListResult:
            return BankListResult(banks=[b for b in ctx.banks if b["bank_id"].startswith("b")])

        async def filter_mcp_tools(self, bank_id, request_context, tools: frozenset[str]) -> frozenset[str]:
            return tools - {"recall"}

        async def filter_retain_facts(self, ctx: RetainFactsContext) -> list[MemoryReview]:
            saw_facts_in_v2.extend((f.text, list(f.tags)) for f in ctx.facts)
            return [MemoryReview(keep=True), MemoryReview(keep=True, tags=[*ctx.facts[1].tags, "from-v2"])]

        async def bank_list_scope(self, request_context: RequestContext) -> BankListScope | None:
            return BankListScope(bank_ids=["b2", "b3", "b9"])

        async def resolve_tag_scope(self, ctx: TagScopeContext):
            return [{"tags": ["user:a"]}]

        async def resolve_write_tag_scope(self, ctx: TagScopeContext) -> list[str] | None:
            return ["user:alice"]

    comp = CompositeOperationValidator(children=[_F1(), _F2()])
    rc = _req_ctx()

    banks = await comp.filter_bank_list(
        BankListContext(
            banks=[{"bank_id": "hidden"}, {"bank_id": "b1"}, {"bank_id": "b2"}, {"bank_id": "x1"}],
            request_context=rc,
        )
    )
    assert banks.banks == [{"bank_id": "b2"}]

    tools = await comp.filter_mcp_tools("b1", rc, frozenset({"retain", "recall", "delete_bank"}))
    assert tools == frozenset({"retain"})

    facts_ctx = RetainFactsContext(
        bank_id="b1",
        document_id=None,
        request_context=rc,
        facts=[
            ReviewedFact(text="f0", fact_type="world", tags=[], entities=[]),
            ReviewedFact(text="f1", fact_type="world", tags=[], entities=[]),
            ReviewedFact(text="f2", fact_type="world", tags=["orig"], entities=[]),
        ],
    )
    reviews = await comp.filter_retain_facts(facts_ctx)
    assert saw_facts_in_v2 == [("f0", []), ("f2", ["from-v1"])]
    assert reviews == [
        MemoryReview(keep=True, tags=None),
        MemoryReview(keep=False, tags=None),
        MemoryReview(keep=True, tags=["from-v1", "from-v2"]),
    ]

    # When no child implements filter_consolidation_actions, composite returns None.
    cons_ctx = ConsolidationActionsContext(
        bank_id="b1",
        request_context=rc,
        actions=[ReviewedConsolidationAction(kind="create", text="obs", tags=[], source_memory_ids=["1"])],
    )
    assert await comp.filter_consolidation_actions(cons_ctx) is None

    scope = await comp.bank_list_scope(rc)
    assert scope == BankListScope(bank_ids=["b2", "b3"])

    class _ScopeOnly(_AcceptAllValidator):
        async def bank_list_scope(self, request_context: RequestContext) -> BankListScope | None:
            return BankListScope(bank_ids=["b1", "b2"])

    class _NoBankPolicy(_AcceptAllValidator):
        """Sibling (e.g. billing) inheriting default bank_list_scope -> None and no filter_bank_list."""

    # No-op sibling must NOT sabotage RBAC's fast SQL BankListScope!
    comp_scoped = CompositeOperationValidator(children=[_ScopeOnly(), _NoBankPolicy()])
    assert await comp_scoped.bank_list_scope(rc) == BankListScope(bank_ids=["b1", "b2"])

    class _FilterSibling(_AcceptAllValidator):
        async def bank_list_scope(self, request_context: RequestContext) -> BankListScope | None:
            return None

        async def filter_bank_list(self, ctx: BankListContext) -> BankListResult:
            return BankListResult(banks=[b for b in ctx.banks if b["bank_id"] != "b2"])

    # When a sibling legitimately falls back to filter_bank_list, composite's filter_bank_list
    # MUST still enforce _ScopeOnly's bank_list_scope (preventing authorization bypass!).
    comp_mixed = CompositeOperationValidator(children=[_ScopeOnly(), _FilterSibling()])
    assert await comp_mixed.bank_list_scope(rc) is None
    filtered_mixed = await comp_mixed.filter_bank_list(
        BankListContext(
            banks=[{"bank_id": "b1"}, {"bank_id": "b2"}, {"bank_id": "b3"}, {"bank_id": "secret"}],
            request_context=rc,
        )
    )
    assert filtered_mixed.banks == [{"bank_id": "b1"}]

    class _KBScopeOnly(_AcceptAllValidator):
        async def knowledge_bank_list_scope(self, request_context: RequestContext) -> BankListScope | None:
            return BankListScope(bank_ids=["kb1", "kb2"])

    class _KBFilter(_AcceptAllValidator):
        async def knowledge_bank_list_scope(self, request_context: RequestContext) -> BankListScope | None:
            return None

        async def filter_knowledge_bank_list(self, ctx: KnowledgeBankListContext) -> BankListResult:
            return BankListResult(banks=[b for b in ctx.banks if b["bank_id"] != "kb2"])

    from hindsight_api.extensions import KnowledgeBankListContext

    assert await CompositeOperationValidator(children=[_KBScopeOnly(), _NoBankPolicy()]).knowledge_bank_list_scope(
        rc
    ) == BankListScope(bank_ids=["kb1", "kb2"])
    kb_mixed = CompositeOperationValidator(children=[_KBScopeOnly(), _KBFilter()])
    assert await kb_mixed.knowledge_bank_list_scope(rc) is None
    assert (
        await kb_mixed.filter_knowledge_bank_list(
            KnowledgeBankListContext(
                banks=[{"bank_id": "kb1"}, {"bank_id": "kb2"}, {"bank_id": "kb3"}],
                request_context=rc,
            )
        )
    ).banks == [{"bank_id": "kb1"}]

    # Alias resolution across intersecting BankListScope children and mixed filter fallback
    class _FakeConn:
        def __init__(self, alias_map: dict[str, str]) -> None:
            self.alias_map = alias_map

        async def fetch(self, _sql, ids):
            return [{"alias": aid, "bank_id": self.alias_map[aid]} for aid in ids if aid in self.alias_map]

    class _FakePool:
        def __init__(self, alias_map: dict[str, str]) -> None:
            self._conn = _FakeConn(alias_map)

        async def acquire(self):
            return self._conn

        async def release(self, _conn) -> None:
            return None

    class _FakeMemoryEngine:
        def __init__(self, backend) -> None:
            self._backend = backend

        async def _get_backend(self):
            return self._backend

    class _AliasScopeChild(_AcceptAllValidator):
        async def bank_list_scope(self, request_context: RequestContext) -> BankListScope | None:
            return BankListScope(bank_ids=["alias-b1", "alias-b2"])

    class _CanonicalScopeChild(_AcceptAllValidator):
        async def bank_list_scope(self, request_context: RequestContext) -> BankListScope | None:
            return BankListScope(bank_ids=["b1"])

    alias_ctx = _DummyContext()
    alias_backend = _FakePool({"alias-b1": "b1", "alias-b2": "b2"})
    alias_ctx.get_memory_engine = lambda: _FakeMemoryEngine(alias_backend)  # type: ignore[method-assign]

    comp_alias_merge = CompositeOperationValidator(children=[_AliasScopeChild(), _CanonicalScopeChild()])
    comp_alias_merge.set_context(alias_ctx)
    assert await comp_alias_merge.bank_list_scope(rc) == BankListScope(bank_ids=["b1"])

    comp_alias_filter = CompositeOperationValidator(children=[_AliasScopeChild(), _FilterSibling()])
    comp_alias_filter.set_context(alias_ctx)
    alias_filtered = await comp_alias_filter.filter_bank_list(
        BankListContext(banks=[{"bank_id": "b1"}, {"bank_id": "b2"}, {"bank_id": "b3"}], request_context=rc)
    )
    assert alias_filtered.banks == [{"bank_id": "b1"}]

    class _NegatedGlob(_AcceptAllValidator):
        async def resolve_write_tag_scope(self, ctx: TagScopeContext) -> list[str] | None:
            return ["user:[!0-9]*"]

    comp_neg = CompositeOperationValidator(children=[_F1(), _NegatedGlob()])
    assert await comp_neg.resolve_write_tag_scope(TagScopeContext(bank_id="b1", request_context=rc)) == []

    class _PrefixBroad(_AcceptAllValidator):
        async def resolve_write_tag_scope(self, ctx: TagScopeContext) -> list[str] | None:
            return ["org:*"]

    class _PrefixNarrow(_AcceptAllValidator):
        async def resolve_write_tag_scope(self, ctx: TagScopeContext) -> list[str] | None:
            return ["org:acme:*"]

    comp_prefix = CompositeOperationValidator(children=[_PrefixBroad(), _PrefixNarrow()])
    assert await comp_prefix.resolve_write_tag_scope(TagScopeContext(bank_id="b1", request_context=rc)) == [
        "org:acme:*"
    ]

    tag_scope = await comp.resolve_tag_scope(TagScopeContext(bank_id="b1", request_context=rc))
    assert tag_scope == [{"tags": ["org:1"]}, {"tags": ["user:a"]}]

    write_scope = await comp.resolve_write_tag_scope(TagScopeContext(bank_id="b1", request_context=rc))
    assert write_scope == ["user:alice"]


# ---------------------------------------------------------------------------
# MemoryDefense / LLMRequest / ModelCall composites
# ---------------------------------------------------------------------------


class _DefenseExt(MemoryDefenseExtension):
    def __init__(self, handler) -> None:
        super().__init__({})
        self._handler = handler

    async def screen(self, *, policy, bank_id, document_id, content, tags) -> DefenseDecision:
        return self._handler(content)


async def test_composite_memory_defense_redact_chaining_and_block_short_circuit() -> None:
    calls: list[str] = []

    d1 = _DefenseExt(
        lambda c: calls.append("d1")
        or DefenseDecision(
            action=DefenseAction.REDACT,
            detector="d1",
            message="scrubbed a",
            redacted_content=c.replace("SECRET1", "[R1]"),
            matched_types=["secret1"],
            hits=[{"detector": "d1", "preview": "SEC...1"}],
        )
    )
    d2 = _DefenseExt(
        lambda c: calls.append("d2")
        or DefenseDecision(
            action=DefenseAction.REDACT,
            detector="d2",
            message="scrubbed b",
            redacted_content=c.replace("SECRET2", "[R2]"),
            matched_types=["secret2"],
            hits=[{"detector": "d2", "preview": "SEC...2"}],
        )
    )
    comp = CompositeMemoryDefense(children=[d1, d2])
    dec = await comp.screen(
        policy=DefensePolicy(enabled=True),
        bank_id="b1",
        document_id=None,
        content="SECRET1 and SECRET2",
        tags=[],
    )
    assert calls == ["d1", "d2"]
    assert dec.action is DefenseAction.REDACT
    assert dec.redacted_content == "[R1] and [R2]"
    assert dec.matched_types == ["secret1", "secret2"]
    assert len(dec.hits) == 2

    calls.clear()
    blocker = _DefenseExt(
        lambda c: calls.append("blocker")
        or DefenseDecision(action=DefenseAction.BLOCK, detector="blocker", message="blocked", matched_types=["pii"])
    )
    after = _DefenseExt(lambda c: calls.append("after") or DefenseDecision(action=DefenseAction.ALLOW))
    comp_block = CompositeMemoryDefense(children=[d1, blocker, after])
    dec_block = await comp_block.screen(
        policy=DefensePolicy(enabled=True),
        bank_id="b1",
        document_id=None,
        content="SECRET1",
        tags=[],
    )
    assert calls == ["d1", "blocker"]
    assert dec_block.action is DefenseAction.BLOCK
    assert dec_block.matched_types == ["secret1", "pii"]


async def test_composite_llm_request_merges_and_propagates_refusal() -> None:
    class _LLMExt(LLMRequestExtension):
        def __init__(self, fn) -> None:
            super().__init__({})
            self._fn = fn

        async def resolve(self, target: LLMRequestTarget) -> LLMRequestOverrides | None:
            return self._fn(target)

    target = LLMRequestTarget(schema="public", bank_id="b1", operation="recall", provider="openai", model="gpt-4o")

    none_comp = CompositeLLMRequestExtension(children=[_LLMExt(lambda _t: None), _LLMExt(lambda _t: None)])
    assert await none_comp.resolve(target) is None

    member = LLMMemberConfig(provider="anthropic", model="claude-3-5-sonnet", api_key=None)
    merged_comp = CompositeLLMRequestExtension(
        children=[
            _LLMExt(lambda _t: LLMRequestOverrides(llm=member, headers={"x-org": "acme"})),
            _LLMExt(lambda _t: LLMRequestOverrides(api_key="sk-tenant", headers={"x-trace": "123"})),
        ]
    )
    res = await merged_comp.resolve(target)
    assert res is not None
    assert res.llm == member
    assert res.api_key == "sk-tenant"
    assert dict(res.headers) == {"x-org": "acme", "x-trace": "123"}

    def _refuse(_t):
        raise LLMRequestRefused("budget spent")

    refuse_comp = CompositeLLMRequestExtension(children=[_LLMExt(_refuse), _LLMExt(lambda _t: None)])
    with pytest.raises(LLMRequestRefused, match="budget spent"):
        await refuse_comp.resolve(target)


def test_composite_model_call_fans_out_and_isolates_errors() -> None:
    recorded_calls: list[str] = []
    recorded_ops: list[str] = []

    class _MC(ModelCallExtension):
        def __init__(self, label: str, fail: bool = False) -> None:
            super().__init__({})
            self.label = label
            self.fail = fail

        def record(self, call: ModelCall) -> None:
            recorded_calls.append(self.label)
            if self.fail:
                raise RuntimeError("telemetry error")

        def record_operation(self, run: OperationRun) -> None:
            recorded_ops.append(self.label)
            if self.fail:
                raise RuntimeError("op telemetry error")

    from datetime import datetime, timezone

    now = datetime.now(timezone.utc)
    call = ModelCall(
        id="c1",
        started_at=now,
        ended_at=now,
        duration_ms=10,
        tenant="public",
        bank_id="b1",
        operation="recall",
        trace_id=None,
        scope="chat",
        call_type="chat",
        provider="openai",
        model="gpt-4o",
        served_by=None,
        success=True,
        error=None,
        input_tokens=1,
        cached_input_tokens=0,
        output_tokens=1,
        thoughts_tokens=0,
        input_count=None,
        finish_reason="stop",
        request_params={},
        metadata={},
        input=[],
        output="ok",
        tool_calls=None,
    )
    op = OperationRun(
        id="op1",
        parent_id=None,
        operation="recall",
        tenant="public",
        bank_id="b1",
        task_id=None,
        queued_at=None,
        started_at=now,
        ended_at=now,
        duration_ms=10,
        success=True,
        error=None,
        model_calls=1,
        model_ms=10,
        input_tokens=1,
        output_tokens=1,
        store_calls=0,
        store_ms=0,
        phases_ms={},
    )

    comp = CompositeModelCallExtension(children=[_MC("a", fail=True), _MC("b")])
    comp.record(call)
    comp.record_operation(op)
    assert recorded_calls == ["a", "b"]
    assert recorded_ops == ["a", "b"]


# ---------------------------------------------------------------------------
# Lifecycle forwarding & empty alembic_version_locations across all 6
# ---------------------------------------------------------------------------


async def test_lifecycle_forwarding_and_empty_alembic_locations(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[str] = []

    class _TrackedHttp(HttpExtension):
        def __init__(self, tag: str) -> None:
            super().__init__({})
            self.tag = tag

        @classmethod
        def alembic_version_locations(cls) -> list[str]:
            return ["/should/never/appear"]

        def get_router(self, memory) -> APIRouter:
            return APIRouter()

        async def on_startup(self) -> None:
            events.append(f"up:{self.tag}")

        async def on_shutdown(self) -> None:
            events.append(f"down:{self.tag}")
            if self.tag == "c1":
                raise RuntimeError("shutdown boom")

    c1, c2 = _TrackedHttp("c1"), _TrackedHttp("c2")
    comp = CompositeHttpExtension(children=[c1, c2])

    ctx = _DummyContext()
    comp.set_context(ctx)
    assert comp.context is ctx
    assert c1.context is ctx
    assert c2.context is ctx

    await comp.on_startup()
    assert events == ["up:c1", "up:c2"]

    with pytest.raises(RuntimeError, match="shutdown boom"):
        await comp.on_shutdown()
    assert events == ["up:c1", "up:c2", "down:c1", "down:c2"]

    for cls in (
        CompositeHttpExtension,
        CompositeMCPExtension,
        CompositeOperationValidator,
        CompositeMemoryDefense,
        CompositeLLMRequestExtension,
        CompositeModelCallExtension,
    ):
        assert cls.alembic_version_locations() == []

    monkeypatch.setenv("HINDSIGHT_API_HTTP_EXTENSION", "hindsight_ext_composite:CompositeHttpExtension")
    monkeypatch.setenv("HINDSIGHT_API_MCP_EXTENSION", "hindsight_ext_composite:CompositeMCPExtension")
    monkeypatch.setenv(
        "HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION",
        "hindsight_ext_composite:CompositeOperationValidator",
    )
    monkeypatch.setenv("HINDSIGHT_API_MEMORY_DEFENSE_EXTENSION", "hindsight_ext_composite:CompositeMemoryDefense")
    monkeypatch.setenv("HINDSIGHT_API_LLM_REQUEST_EXTENSION", "hindsight_ext_composite:CompositeLLMRequestExtension")
    monkeypatch.setenv("HINDSIGHT_API_MODEL_CALL_EXTENSION", "hindsight_ext_composite:CompositeModelCallExtension")
    assert collect_alembic_version_locations() == []
