"""Unit tests for all 6 composite wrappers, lifecycle forwarding, and hook parity."""

from __future__ import annotations

import inspect
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient
from fastmcp import FastMCP
from hindsight_api.api.http import HttpObservabilityMiddleware
from hindsight_api.api.unknown_params import UnknownParamsRoute
from hindsight_api.config import LLMMemberConfig
from hindsight_api.extensions import (
    BankListContext, BankListResult, BankListScope, BankWriteContext, BankWriteOperation, ConsolidationActionsContext,
    DefenseAction, DefenseDecision, DefensePolicy, ExtensionContext, HttpExtension, KnowledgeBankListContext,
    LLMRequestExtension, LLMRequestOverrides, LLMRequestRefused, LLMRequestTarget, MCPExtension, MemoryDefenseExtension,
    MemoryReview, MemoryUpdateResult, ModelCall, ModelCallExtension, OperationRun, OperationValidatorExtension,
    RecallContext, ReflectContext, RetainContext, RetainFactsContext, RetainResult, ReviewedConsolidationAction,
    ReviewedFact, TagScopeContext, ValidationResult,
)
from hindsight_api.extensions.loader import collect_alembic_version_locations, load_extension
from hindsight_api.extensions.validator_instrumentation import _HOOK_PREFIXES, instrument_operation_validator
from hindsight_api.models import RequestContext

from hindsight_ext_composite import (
    CompositeHttpExtension, CompositeLLMRequestExtension, CompositeMCPExtension,
    CompositeMemoryDefense, CompositeModelCallExtension, CompositeOperationValidator,
)
from hindsight_ext_composite.composites import _extract_mcp_tool_names


class _DummyContext(ExtensionContext):
    async def run_migration(self, schema: str) -> None:
        return None

    def get_memory_engine(self):  # type: ignore[override]
        return object()


def _req_ctx() -> RequestContext:
    return RequestContext(tenant_id="tenant-1", api_key_id="key-1")


async def _coro(val: Any) -> Any:
    return val


class _HttpA(HttpExtension):
    def get_router(self, memory) -> APIRouter:
        r = APIRouter(prefix="/a")
        r.add_api_route("/ping", lambda: {"ext": "a", "cfg": self.config.get("label")}, methods=["GET"])
        r.add_api_route("/items", lambda: {"created": True}, methods=["POST"])
        return r

    def get_root_router(self, memory) -> APIRouter | None:
        r = APIRouter()
        r.add_api_route("/.well-known/a", lambda: {"ok": "a"}, methods=["GET"])
        return r


class _HttpB(HttpExtension):
    def get_router(self, memory) -> APIRouter:
        r = APIRouter(prefix="/b")
        r.add_api_route("/ping", lambda: {"ext": "b", "cfg": self.config.get("label")}, methods=["GET"])
        return r


def _http_ext(
    *, prefix: str = "", routes: list[tuple[str, str, Any]] | None = None,
    root_routes: list[tuple[str, str, Any]] | None = None, nested_routes: list[tuple[str, str, Any]] | None = None,
) -> HttpExtension:
    class _Ext(HttpExtension):
        def get_router(self, memory) -> APIRouter:
            r = APIRouter(prefix=prefix)
            for m, p, v in routes or []:
                r.add_api_route(p, lambda val=v: val, methods=[m])
            if nested_routes:
                inner = APIRouter()
                for m, p, v in nested_routes:
                    inner.add_api_route(p, lambda val=v: val, methods=[m])
                r.include_router(inner)
            return r

        def get_root_router(self, memory) -> APIRouter | None:
            if not root_routes:
                return None
            r = APIRouter()
            for m, p, v in root_routes:
                r.add_api_route(p, lambda val=v: val, methods=[m])
            return r

    return _Ext({})


class _AcceptAllValidator(OperationValidatorExtension):
    def __init__(self, config: dict[str, str] | None = None) -> None:
        super().__init__(config or {})

    async def validate_retain(self, ctx: RetainContext) -> ValidationResult:
        return ValidationResult.accept()

    async def validate_recall(self, ctx: RecallContext) -> ValidationResult:
        return ValidationResult.accept()

    async def validate_reflect(self, ctx: ReflectContext) -> ValidationResult:
        return ValidationResult.accept()


def _validator(**hooks: Any) -> OperationValidatorExtension:
    def _wrap(fn: Any):
        async def _method(_self: Any, *args: Any, **kwargs: Any) -> Any:
            res = fn(*args, **kwargs)
            return await res if inspect.isawaitable(res) else res

        return _method

    return type("_V", (_AcceptAllValidator,), {k: _wrap(v) for k, v in hooks.items()})()


def test_composite_http_and_mcp(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HINDSIGHT_API_HTTP_EXTENSION", "hindsight_ext_composite:CompositeHttpExtension")
    monkeypatch.setenv("HINDSIGHT_API_HTTP_TARGETS", f"{__name__}:_HttpA, {__name__}:_HttpB")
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

    with pytest.raises(ValueError, match="non-empty 'targets'"):
        CompositeHttpExtension({})
    assert CompositeHttpExtension(children=[_http_ext(), _http_ext()]).get_root_router(None) is None

    app_m = FastAPI()
    app_m.include_router(
        CompositeHttpExtension(children=[_HttpA({}), _http_ext(prefix="/a", routes=[("GET", "/items", [{"ok": True}])])]).get_router(None),
        prefix="/ext",
    )
    client_m = TestClient(app_m)
    assert client_m.post("/ext/a/items").json() == {"created": True} and client_m.get("/ext/a/items").json() == [{"ok": True}]

    for comp, getter, pat in (
        (CompositeHttpExtension(children=[_HttpA({}), _http_ext(prefix="/a", routes=[("GET", "/ping", {"dup": 1})])]), "get_router", r"Duplicate HTTP route \(GET, '/a/ping'\)"),
        (CompositeHttpExtension(children=[_HttpA({}), _http_ext(root_routes=[("GET", "/.well-known/a", {"dup": 1})])]), "get_root_router", r"Duplicate HTTP route \(GET, '/.well-known/a'\)"),
        (CompositeHttpExtension(children=[_HttpA({}), _http_ext(prefix="/a", nested_routes=[("GET", "/ping", {"nested": True})])]), "get_router", r"Duplicate HTTP route \(GET, '/a/ping'\)"),
    ):
        with pytest.raises(ValueError, match=pat):
            getattr(comp, getter)(None)

    ctx = _DummyContext()
    comp_nested = CompositeHttpExtension(children=[_HttpA({}), _http_ext(prefix="/nested", nested_routes=[("GET", "/check", {"nested": True})])])
    router = comp_nested.get_router(SimpleNamespace(_ext_ctx=ctx))  # type: ignore[arg-type]
    root_multi = CompositeHttpExtension(children=[_HttpA({}), _http_ext(root_routes=[("GET", "/.well-known/b", {"ok": "b"})])]).get_root_router(None)
    assert root_multi is not None and router.route_class is UnknownParamsRoute and root_multi.route_class is UnknownParamsRoute
    assert all(r.original_router.route_class is UnknownParamsRoute for r in router.routes if hasattr(r, "original_router"))
    assert comp_nested.context is ctx and comp_nested.children[0].context is ctx

    app_obs = FastAPI()
    app_obs.include_router(router, prefix="/ext")
    app_obs.include_router(root_multi)
    app_obs.add_middleware(HttpObservabilityMiddleware)
    obs_client = TestClient(app_obs)
    assert obs_client.get("/.well-known/a").json() == {"ok": "a"}
    for url, ignored in (("/ext/a/ping?bogus=1", "bogus"), ("/ext/nested/check?extra=2", "extra"), ("/.well-known/b?root_q=1", "root_q")):
        resp = obs_client.get(url)
        assert resp.status_code == 200 and resp.headers.get("x-ignored-params") == ignored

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

            @mcp.tool(name="custom_alias")
            async def impl_b(w: str) -> str:
                return f"alias:{w}"

    class _MCPDup(MCPExtension):
        def register_tools(self, mcp: FastMCP, memory) -> None:
            @mcp.tool(name="tool_a")
            async def colliding(z: str) -> str:
                return z

    class _MCPBareDup(MCPExtension):
        def register_tools(self, mcp: FastMCP, memory) -> None:
            @mcp.tool
            async def custom_alias(z: str) -> str:
                return z

    mcp_ok = FastMCP("test-ok")
    CompositeMCPExtension(children=[_MCPA({}), _MCPB({})]).register_tools(mcp_ok, None)
    assert {"tool_a", "tool_b", "custom_alias"} <= _extract_mcp_tool_names(mcp_ok)
    with pytest.raises(ValueError, match="Duplicate MCP tool 'tool_a'"):
        CompositeMCPExtension(children=[_MCPA({}), _MCPDup({})]).register_tools(FastMCP("test-dup"), None)
    with pytest.raises(ValueError, match="Duplicate MCP tool 'custom_alias'"):
        CompositeMCPExtension(children=[_MCPB({}), _MCPBareDup({})]).register_tools(FastMCP("test-bare-dup"), None)


async def test_composite_operation_validator_hooks_enrichment_broadcast_and_scopes() -> None:
    upstream_hooks = {
        n for n in dir(OperationValidatorExtension)
        if not n.startswith("_") and any(n == p or n.startswith(p) for p in _HOOK_PREFIXES)
        and inspect.iscoroutinefunction(getattr(OperationValidatorExtension, n))
    }
    overridden = {
        n for n in upstream_hooks
        if getattr(CompositeOperationValidator, n) is not getattr(OperationValidatorExtension, n)
        and inspect.iscoroutinefunction(getattr(CompositeOperationValidator, n))
    }
    assert overridden == upstream_hooks
    comp_inst = CompositeOperationValidator(children=[_AcceptAllValidator()])
    assert instrument_operation_validator(comp_inst) is comp_inst
    assert hasattr(comp_inst.validate_retain, "__wrapped__") and hasattr(comp_inst.filter_retain_facts, "__wrapped__")

    calls: list[str] = []
    comp_rej = CompositeOperationValidator(
        children=[
            _validator(validate_retain=lambda _c: calls.append("v1") or ValidationResult.reject("quota exceeded", status_code=402, retry=True)),
            _validator(validate_retain=lambda _c: calls.append("v2") or ValidationResult.accept()),
        ]
    )
    res = await comp_rej.validate_retain(RetainContext(bank_id="b1", contents=[{"content": "hi"}], request_context=_req_ctx()))
    assert calls == ["v1"] and (res.allowed, res.reason, res.status_code, res.retry) == (False, "quota exceeded", 402, True)

    seen_contents, seen_tags = [], []
    comp_enr = CompositeOperationValidator(
        children=[
            _validator(
                validate_retain=lambda c: ValidationResult.accept_with(contents=[{**i, "tags": [*i.get("tags", []), "t1"]} for i in c.contents]),
                validate_recall=lambda _c: ValidationResult.accept_with(tags=["user:a"], tags_match="all"),
            ),
            _validator(
                validate_retain=lambda c: seen_contents.extend(c.contents) or ValidationResult.accept_with(contents=[{**i, "tags": [*i.get("tags", []), "t2"]} for i in c.contents]),
                validate_recall=lambda c: seen_tags.extend(c.tags or []) or ValidationResult.accept_with(tag_groups=[{"tags": ["user:a"], "match": "all"}]),
            ),
        ]
    )
    retain_ctx = RetainContext(bank_id="b1", contents=[{"content": "hello"}], request_context=_req_ctx())
    retain_res = await comp_enr.validate_retain(retain_ctx)
    assert retain_ctx.contents == [{"content": "hello"}] and seen_contents == [{"content": "hello", "tags": ["t1"]}]
    assert retain_res.allowed and retain_res.contents == [{"content": "hello", "tags": ["t1", "t2"]}]

    recall_res = await comp_enr.validate_recall(RecallContext(bank_id="b1", query="q", request_context=_req_ctx()))
    assert seen_tags == ["user:a"] and (recall_res.tags, recall_res.tags_match, recall_res.tag_groups) == (["user:a"], "all", [{"tags": ["user:a"], "match": "all"}])

    delivered: list[str] = []

    def _boom_c1(_r: RetainResult) -> None:
        delivered.append("c1")
        raise RuntimeError("boom in c1")

    comp_bc = CompositeOperationValidator(children=[_validator(on_retain_complete=_boom_c1), _validator(on_retain_complete=lambda _r: delivered.append("c2"))])
    with pytest.raises(RuntimeError, match="boom in c1"):
        await comp_bc.on_retain_complete(RetainResult(bank_id="b1", contents=[], request_context=_req_ctx(), document_id=None, fact_type_override=None, unit_ids=[]))
    assert delivered == ["c1", "c2"]

    bw_ops, mu_actions = [], []
    comp_bw = CompositeOperationValidator(
        children=[
            _validator(validate_bank_write=lambda c: bw_ops.append(c.operation) or ValidationResult.accept(), on_memory_update_complete=lambda r: mu_actions.append(f"c1:{r.action}")),
            _validator(validate_bank_write=lambda _c: ValidationResult.reject("config locked", status_code=403), on_memory_update_complete=lambda r: mu_actions.append(f"c2:{r.action}")),
        ]
    )
    bw_res = await comp_bw.validate_bank_write(BankWriteContext(bank_id="b1", operation=BankWriteOperation.UPDATE_BANK_CONFIG, request_context=_req_ctx()))
    await comp_bw.on_memory_update_complete(MemoryUpdateResult(bank_id="b1", memory_id="m1", request_context=_req_ctx(), action="edit"))
    assert bw_ops == [BankWriteOperation.UPDATE_BANK_CONFIG] and (bw_res.allowed, bw_res.reason) == (False, "config locked") and mu_actions == ["c1:edit", "c2:edit"]

    saw_facts_in_v2: list[tuple[str, list[str]]] = []
    f1 = _validator(
        filter_bank_list=lambda ctx: BankListResult(banks=[b for b in ctx.banks if b["bank_id"] != "hidden"]),
        filter_mcp_tools=lambda _b, _rc, tools: tools - {"delete_bank"},
        filter_retain_facts=lambda _ctx: [MemoryReview(keep=True), MemoryReview(keep=False), MemoryReview(keep=True, tags=["from-v1"])],
        bank_list_scope=lambda _rc: BankListScope(bank_ids=["b1", "b2", "b3"]),
        resolve_tag_scope=lambda _ctx: [{"tags": ["org:1"]}],
        resolve_write_tag_scope=lambda _ctx: ["user:*"],
    )
    f2 = _validator(
        filter_bank_list=lambda ctx: BankListResult(banks=[b for b in ctx.banks if b["bank_id"].startswith("b")]),
        filter_mcp_tools=lambda _b, _rc, tools: tools - {"recall"},
        filter_retain_facts=lambda ctx: saw_facts_in_v2.extend((f.text, list(f.tags)) for f in ctx.facts)
        or [MemoryReview(keep=True), MemoryReview(keep=True, tags=[*ctx.facts[1].tags, "from-v2"])],
        bank_list_scope=lambda _rc: BankListScope(bank_ids=["b2", "b3", "b9"]),
        resolve_tag_scope=lambda _ctx: [{"tags": ["user:a"]}],
        resolve_write_tag_scope=lambda _ctx: ["user:alice"],
    )
    comp = CompositeOperationValidator(children=[f1, f2])
    rc = _req_ctx()

    assert (await comp.filter_bank_list(BankListContext(banks=[{"bank_id": "hidden"}, {"bank_id": "b1"}, {"bank_id": "b2"}, {"bank_id": "x1"}], request_context=rc))).banks == [{"bank_id": "b2"}]
    assert await comp.filter_mcp_tools("b1", rc, frozenset({"retain", "recall", "delete_bank"})) == frozenset({"retain"})

    reviews = await comp.filter_retain_facts(
        RetainFactsContext(
            bank_id="b1", document_id=None, request_context=rc,
            facts=[ReviewedFact(text="f0", fact_type="world", tags=[], entities=[]), ReviewedFact(text="f1", fact_type="world", tags=[], entities=[]), ReviewedFact(text="f2", fact_type="world", tags=["orig"], entities=[])],
        )
    )
    assert saw_facts_in_v2 == [("f0", []), ("f2", ["from-v1"])]
    assert reviews == [MemoryReview(keep=True, tags=None), MemoryReview(keep=False, tags=None), MemoryReview(keep=True, tags=["from-v1", "from-v2"])]
    assert await comp.filter_consolidation_actions(
        ConsolidationActionsContext(bank_id="b1", request_context=rc, actions=[ReviewedConsolidationAction(kind="create", text="obs", tags=[], source_memory_ids=["1"])])
    ) is None
    assert await comp.bank_list_scope(rc) == BankListScope(bank_ids=["b2", "b3"])

    scope_only = _validator(bank_list_scope=lambda _rc: BankListScope(bank_ids=["b1", "b2"]))
    no_policy = _validator()
    filter_sibling = _validator(bank_list_scope=lambda _rc: None, filter_bank_list=lambda ctx: BankListResult(banks=[b for b in ctx.banks if b["bank_id"] != "b2"]))
    assert await CompositeOperationValidator(children=[scope_only, no_policy]).bank_list_scope(rc) == BankListScope(bank_ids=["b1", "b2"])
    comp_mixed = CompositeOperationValidator(children=[scope_only, filter_sibling])
    assert await comp_mixed.bank_list_scope(rc) is None
    assert (await comp_mixed.filter_bank_list(BankListContext(banks=[{"bank_id": "b1"}, {"bank_id": "b2"}, {"bank_id": "b3"}, {"bank_id": "secret"}], request_context=rc))).banks == [{"bank_id": "b1"}]

    kb_scope = _validator(knowledge_bank_list_scope=lambda _rc: BankListScope(bank_ids=["kb1", "kb2"]))
    kb_filter = _validator(knowledge_bank_list_scope=lambda _rc: None, filter_knowledge_bank_list=lambda ctx: BankListResult(banks=[b for b in ctx.banks if b["bank_id"] != "kb2"]))
    assert await CompositeOperationValidator(children=[kb_scope, no_policy]).knowledge_bank_list_scope(rc) == BankListScope(bank_ids=["kb1", "kb2"])
    kb_mixed = CompositeOperationValidator(children=[kb_scope, kb_filter])
    assert await kb_mixed.knowledge_bank_list_scope(rc) is None
    assert (await kb_mixed.filter_knowledge_bank_list(KnowledgeBankListContext(banks=[{"bank_id": "kb1"}, {"bank_id": "kb2"}, {"bank_id": "kb3"}], request_context=rc))).banks == [{"bank_id": "kb1"}]

    alias_map = {"alias-b1": "b1", "alias-b2": "b2"}
    conn_stub = SimpleNamespace(fetch=lambda _sql, ids: _coro([{"alias": aid, "bank_id": alias_map[aid]} for aid in ids if aid in alias_map]))
    pool_stub = SimpleNamespace(acquire=lambda: _coro(conn_stub), release=lambda _c: _coro(None))
    alias_ctx = _DummyContext()
    alias_ctx.get_memory_engine = lambda: SimpleNamespace(_get_backend=lambda: _coro(pool_stub))  # type: ignore[method-assign]
    alias_child = _validator(bank_list_scope=lambda _rc: BankListScope(bank_ids=["alias-b1", "alias-b2"]))
    canon_child = _validator(bank_list_scope=lambda _rc: BankListScope(bank_ids=["b1"]))

    comp_alias_merge = CompositeOperationValidator(children=[alias_child, canon_child])
    comp_alias_merge.set_context(alias_ctx)
    assert await comp_alias_merge.bank_list_scope(rc) == BankListScope(bank_ids=["b1"])

    comp_alias_filter = CompositeOperationValidator(children=[alias_child, filter_sibling])
    comp_alias_filter.set_context(alias_ctx)
    assert (await comp_alias_filter.filter_bank_list(BankListContext(banks=[{"bank_id": "b1"}, {"bank_id": "b2"}, {"bank_id": "b3"}], request_context=rc))).banks == [{"bank_id": "b1"}]

    tag_ctx = TagScopeContext(bank_id="b1", request_context=rc)
    assert await CompositeOperationValidator(children=[f1, _validator(resolve_write_tag_scope=lambda _c: ["user:[!0-9]*"])]).resolve_write_tag_scope(tag_ctx) == []
    assert await CompositeOperationValidator(children=[_validator(resolve_write_tag_scope=lambda _c: ["org:*"]), _validator(resolve_write_tag_scope=lambda _c: ["org:acme:*"])]).resolve_write_tag_scope(tag_ctx) == ["org:acme:*"]
    assert await comp.resolve_tag_scope(tag_ctx) == [{"tags": ["org:1"]}, {"tags": ["user:a"]}]
    assert await comp.resolve_write_tag_scope(tag_ctx) == ["user:alice"]


async def test_composite_defense_llm_request_model_call_and_lifecycle(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    mk_def = lambda fn: type("_D", (MemoryDefenseExtension,), {"screen": lambda _s, *, policy, bank_id, document_id, content, tags: _coro(fn(content))})({})  # noqa: E731
    d1 = mk_def(lambda c: calls.append("d1") or DefenseDecision(action=DefenseAction.REDACT, detector="d1", message="scrubbed a", redacted_content=c.replace("SECRET1", "[R1]"), matched_types=["secret1"], hits=[{"detector": "d1", "preview": "SEC...1"}]))
    d2 = mk_def(lambda c: calls.append("d2") or DefenseDecision(action=DefenseAction.REDACT, detector="d2", message="scrubbed b", redacted_content=c.replace("SECRET2", "[R2]"), matched_types=["secret2"], hits=[{"detector": "d2", "preview": "SEC...2"}]))
    dec = await CompositeMemoryDefense(children=[d1, d2]).screen(policy=DefensePolicy(enabled=True), bank_id="b1", document_id=None, content="SECRET1 and SECRET2", tags=[])
    assert calls == ["d1", "d2"] and dec.action is DefenseAction.REDACT and dec.redacted_content == "[R1] and [R2]"
    assert dec.matched_types == ["secret1", "secret2"] and len(dec.hits) == 2

    calls.clear()
    blocker = mk_def(lambda _c: calls.append("blocker") or DefenseDecision(action=DefenseAction.BLOCK, detector="blocker", message="blocked", matched_types=["pii"]))
    after = mk_def(lambda _c: calls.append("after") or DefenseDecision(action=DefenseAction.ALLOW))
    dec_block = await CompositeMemoryDefense(children=[d1, blocker, after]).screen(policy=DefensePolicy(enabled=True), bank_id="b1", document_id=None, content="SECRET1", tags=[])
    assert calls == ["d1", "blocker"] and dec_block.action is DefenseAction.BLOCK and dec_block.matched_types == ["secret1", "pii"]

    mk_llm = lambda fn: type("_L", (LLMRequestExtension,), {"resolve": lambda _s, t: _coro(fn(t))})({})  # noqa: E731
    target = LLMRequestTarget(schema="public", bank_id="b1", operation="recall", provider="openai", model="gpt-4o")
    assert await CompositeLLMRequestExtension(children=[]).resolve(target) is None
    with pytest.raises(ValueError, match="non-empty 'targets'"):
        CompositeLLMRequestExtension({})
    assert await CompositeLLMRequestExtension(children=[mk_llm(lambda _t: None), mk_llm(lambda _t: None)]).resolve(target) is None

    member = LLMMemberConfig(provider="anthropic", model="claude-3-5-sonnet", api_key=None)
    res = await CompositeLLMRequestExtension(
        children=[mk_llm(lambda _t: LLMRequestOverrides(llm=member, headers={"x-org": "acme"})), mk_llm(lambda _t: LLMRequestOverrides(api_key="sk-tenant", headers={"x-trace": "123"}))]
    ).resolve(target)
    assert res is not None and res.llm == member and res.api_key == "sk-tenant" and dict(res.headers) == {"x-org": "acme", "x-trace": "123"}

    def _refuse(_t):
        raise LLMRequestRefused("budget spent")

    with pytest.raises(LLMRequestRefused, match="budget spent"):
        await CompositeLLMRequestExtension(children=[mk_llm(_refuse), mk_llm(lambda _t: None)]).resolve(target)

    recorded_calls, recorded_ops = [], []

    class _MC(ModelCallExtension):
        def __init__(self, label: str, fail: bool = False) -> None:
            super().__init__({})
            self.label, self.fail = label, fail

        def record(self, call: ModelCall) -> None:
            recorded_calls.append(self.label)
            if self.fail:
                raise RuntimeError("telemetry error")

        def record_operation(self, run: OperationRun) -> None:
            recorded_ops.append(self.label)
            if self.fail:
                raise RuntimeError("op telemetry error")

    now = datetime.now(UTC)
    call = ModelCall(
        id="c1", started_at=now, ended_at=now, duration_ms=10, tenant="public", bank_id="b1", operation="recall",
        trace_id=None, scope="chat", call_type="chat", provider="openai", model="gpt-4o", served_by=None, success=True,
        error=None, input_tokens=1, cached_input_tokens=0, output_tokens=1, thoughts_tokens=0, input_count=None,
        finish_reason="stop", request_params={}, metadata={}, input=[], output="ok", tool_calls=None,
    )
    op = OperationRun(
        id="op1", parent_id=None, operation="recall", tenant="public", bank_id="b1", task_id=None, queued_at=None,
        started_at=now, ended_at=now, duration_ms=10, success=True, error=None, model_calls=1, model_ms=10,
        input_tokens=1, output_tokens=1, store_calls=0, store_ms=0, phases_ms={},
    )
    comp_mc = CompositeModelCallExtension(children=[_MC("a", fail=True), _MC("b")])
    comp_mc.record(call)
    comp_mc.record_operation(op)
    assert recorded_calls == ["a", "b"] and recorded_ops == ["a", "b"]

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
    comp_http = CompositeHttpExtension(children=[c1, c2])
    ctx = _DummyContext()
    comp_http.set_context(ctx)
    assert comp_http.context is ctx and c1.context is ctx and c2.context is ctx
    await comp_http.on_startup()
    assert events == ["up:c1", "up:c2"]
    with pytest.raises(RuntimeError, match="shutdown boom"):
        await comp_http.on_shutdown()
    assert events == ["up:c1", "up:c2", "down:c1", "down:c2"]

    for env_key, cls in (
        ("HINDSIGHT_API_HTTP_EXTENSION", CompositeHttpExtension),
        ("HINDSIGHT_API_MCP_EXTENSION", CompositeMCPExtension),
        ("HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION", CompositeOperationValidator),
        ("HINDSIGHT_API_MEMORY_DEFENSE_EXTENSION", CompositeMemoryDefense),
        ("HINDSIGHT_API_LLM_REQUEST_EXTENSION", CompositeLLMRequestExtension),
        ("HINDSIGHT_API_MODEL_CALL_EXTENSION", CompositeModelCallExtension),
    ):
        assert cls.alembic_version_locations() == []
        monkeypatch.setenv(env_key, f"hindsight_ext_composite:{cls.__name__}")
    assert collect_alembic_version_locations() == []


def test_composite_classes_cover_all_upstream_extension_methods() -> None:
    """Every public hook method declared on the 6 upstream Extension bases must be forwarded by its Composite* class."""
    for base_cls, composite_cls in (
        (HttpExtension, CompositeHttpExtension),
        (MCPExtension, CompositeMCPExtension),
        (OperationValidatorExtension, CompositeOperationValidator),
        (MemoryDefenseExtension, CompositeMemoryDefense),
        (LLMRequestExtension, CompositeLLMRequestExtension),
        (ModelCallExtension, CompositeModelCallExtension),
    ):
        expected_hooks = {
            name
            for name, attr in base_cls.__dict__.items()
            if not name.startswith("_") and (callable(attr) or isinstance(attr, (classmethod, staticmethod)))
        }
        missing = sorted(name for name in expected_hooks if name not in composite_cls.__dict__)
        assert not missing, f"{composite_cls.__name__} missing upstream hook(s) from {base_cls.__name__}: {missing}"
