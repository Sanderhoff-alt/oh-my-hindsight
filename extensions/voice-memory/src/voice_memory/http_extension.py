"""HttpExtension exposing read-only per-bank ASR usage list and stats routes."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Annotated, Any, Literal, TypeVar
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from hindsight_api.api.passthrough_headers import collect_passthrough_headers
from hindsight_api.config import get_config
from hindsight_api.extensions import AuthenticationError, OperationValidationError
from hindsight_api.extensions.http import HttpExtension
from hindsight_api.models import RequestContext
from hindsight_api.pagination import trim_to

from voice_memory.config import VoiceMemoryConfig, load_voice_memory_config
from voice_memory.models import AsrUsageListResponse, AsrUsageStatsResponse
from voice_memory.repository import AsrUsageRepository, resolve_bank_internal_id, resolve_current_schema_name

logger = logging.getLogger(__name__)
TResp = TypeVar("TResp")


def _parse_iso_datetime(value: str | None, param: str) -> datetime | None:
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    except ValueError:
        raise HTTPException(status_code=400, detail=f"Invalid {param}: '{value}' is not an ISO-8601 datetime.") from None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed


def _get_request_context(request: Request, authorization: str | None = Header(default=None)) -> RequestContext:
    if (cached := getattr(request.state, "hs_request_context", None)) is not None:
        return cached
    api_key = (authorization[7:] if authorization.lower().startswith("bearer ") else authorization).strip() if authorization else None
    context = RequestContext(
        api_key=api_key,
        extra_headers=collect_passthrough_headers(request.headers.raw, get_config().extension_passthrough_headers),
    )
    request.state.hs_request_context = context
    return context


class VoiceMemoryHttpExtension(HttpExtension):
    """Read-only ASR usage endpoints mounted under ``/ext/voice/v1/...``."""

    def __init__(self, config: dict[str, str] | None = None, *, settings: VoiceMemoryConfig | None = None) -> None:
        super().__init__(dict(config or {}))
        self._settings = settings or load_voice_memory_config()
        self._memory: Any = None
        self._repo: AsrUsageRepository | None = None

    def _get_repository(self, memory: Any) -> AsrUsageRepository:
        if self._repo is None:
            self._repo = AsrUsageRepository(memory=memory, config=self._settings)
        return self._repo

    async def _execute_bank_usage_read(
        self,
        memory: Any,
        bank_id: str,
        request_context: RequestContext,
        start_date: str | None,
        end_date: str | None,
        route_path: str,
        query_fn: Callable[[str, str, UUID, datetime | None, datetime | None], Awaitable[TResp]],
        *,
        stats_period: str | None = None,
        validate_stats_window: bool = False,
    ) -> TResp:
        try:
            parsed_start = _parse_iso_datetime(start_date, "start_date")
            parsed_end = _parse_iso_datetime(end_date, "end_date")
            if validate_stats_window and (parsed_start is not None or parsed_end is not None):
                if stats_period is not None:
                    raise HTTPException(status_code=422, detail="Cannot combine custom start_date/end_date with period.")
                if parsed_start is not None and parsed_end is not None and parsed_start >= parsed_end:
                    raise HTTPException(status_code=422, detail="start_date must be earlier than end_date.")

            resolve_alias = getattr(memory, "resolve_bank_alias", None)
            canonical_bank_id = await resolve_alias(bank_id, request_context=request_context) if callable(resolve_alias) else bank_id
            await memory.refuse_knowledge_bank(canonical_bank_id, request_context=request_context)
            if await memory.get_bank_profile(canonical_bank_id, request_context=request_context) is None:
                raise HTTPException(status_code=404, detail=f"Bank '{bank_id}' not found")
            await memory._refuse_bank_wide_if_scoped(canonical_bank_id, request_context, "read the bank's ASR usage")
            tenant_schema = resolve_current_schema_name()
            if (bank_internal_id := await resolve_bank_internal_id(memory, canonical_bank_id)) is None:
                raise HTTPException(status_code=404, detail=f"Bank '{bank_id}' not found")
            return await query_fn(tenant_schema, canonical_bank_id, bank_internal_id, parsed_start, parsed_end)
        except OperationValidationError as exc:
            raise HTTPException(status_code=exc.status_code, detail=exc.reason) from None
        except (AuthenticationError, HTTPException):
            raise
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from None
        except Exception as exc:
            logger.exception("Unhandled error in GET %s", route_path)
            raise HTTPException(status_code=500, detail="Internal server error") from exc

    def get_router(self, memory: Any) -> APIRouter:
        self._memory = memory
        self._get_repository(memory)
        router = APIRouter()

        @router.get(
            "/voice/v1/banks/{bank_id}/asr-usage",
            summary="List ASR usage attempts",
            description="List recorded ASR usage attempts for the current bank instance, newest first.",
            operation_id="list_asr_usage",
            tags=["Voice Memory"],
            response_model=AsrUsageListResponse,
        )
        async def api_list_asr_usage(
            bank_id: str,
            request_context: Annotated[RequestContext, Depends(_get_request_context)],
            provider: str | None = Query(None, description="Filter by ASR provider (e.g. qianfan)"),
            model: str | None = Query(None, description="Filter by ASR model (e.g. qianfan-asr-v1)"),
            status: str | None = Query(None, description="Filter by attempt status (succeeded, failed, in_progress, unknown)"),
            start_date: str | None = Query(None, description="Filter from this ISO datetime (inclusive)"),
            end_date: str | None = Query(None, description="Filter until this ISO datetime (exclusive)"),
            limit: Annotated[int, Query(ge=1, description="Max items to return. Values above 500 are trimmed to 500."), trim_to(500)] = 50,
            offset: int = Query(0, ge=0, description="Offset for pagination"),
        ) -> AsrUsageListResponse:
            return await self._execute_bank_usage_read(
                memory, bank_id, request_context, start_date, end_date,
                f"/ext/voice/v1/banks/{bank_id}/asr-usage",
                lambda schema, cid, bid, s, e: self._get_repository(memory).list_usage(
                    tenant_schema=schema, bank_id=cid, bank_internal_id=bid,
                    provider=provider, model=model, status=status, start_date=s, end_date=e, limit=limit, offset=offset,
                ),
            )

        @router.get(
            "/voice/v1/banks/{bank_id}/asr-usage/stats",
            summary="ASR usage statistics",
            description="Get ASR attempt counts and input/provider audio duration sums grouped by time bucket.",
            operation_id="asr_usage_stats",
            tags=["Voice Memory"],
            response_model=AsrUsageStatsResponse,
        )
        async def api_asr_usage_stats(
            bank_id: str,
            request_context: Annotated[RequestContext, Depends(_get_request_context)],
            period: Literal["1d", "7d", "30d"] | None = Query(None, description="Time period: 1d (by hour), 7d (default), or 30d (by day)"),
            split_by: Literal["model", "provider"] | None = Query(None, description="Also split each bucket and total by model or provider (returned in `series`)"),
            start_date: str | None = Query(None, description="Custom window start ISO datetime (inclusive)"),
            end_date: str | None = Query(None, description="Custom window end ISO datetime (exclusive)"),
        ) -> AsrUsageStatsResponse:
            return await self._execute_bank_usage_read(
                memory, bank_id, request_context, start_date, end_date,
                f"/ext/voice/v1/banks/{bank_id}/asr-usage/stats",
                lambda schema, cid, bid, s, e: self._get_repository(memory).get_usage_stats(
                    tenant_schema=schema, bank_id=cid, bank_internal_id=bid,
                    period=period or "7d", split_by=split_by, start_date=s, end_date=e,
                ),
                stats_period=period,
                validate_stats_window=True,
            )

        return router

    async def on_startup(self) -> None:
        return None

    async def on_shutdown(self) -> None:
        if self._repo is not None:
            await self._repo.close()
