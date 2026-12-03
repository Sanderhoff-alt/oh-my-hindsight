"""HttpExtension exposing read-only per-bank ASR usage list and stats routes."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Annotated, Any, Literal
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
from voice_memory.repository import (
    AsrUsageRepository,
    resolve_bank_internal_id,
    resolve_current_schema_name,
)

logger = logging.getLogger(__name__)


def _parse_iso_datetime(value: str | None, param: str) -> datetime | None:
    """Parse an ISO-8601 query parameter into a tz-aware UTC datetime, or raise HTTP 400."""
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid {param}: '{value}' is not an ISO-8601 datetime.",
        ) from None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed


def _get_request_context(
    request: Request,
    authorization: str | None = Header(default=None),
) -> RequestContext:
    """Build RequestContext identically to core Hindsight HTTP endpoints."""
    cached = getattr(request.state, "hs_request_context", None)
    if cached is not None:
        return cached
    api_key = None
    if authorization:
        if authorization.lower().startswith("bearer "):
            api_key = authorization[7:].strip()
        else:
            api_key = authorization.strip()
    extra_headers = collect_passthrough_headers(
        request.headers.raw,
        get_config().extension_passthrough_headers,
    )
    context = RequestContext(api_key=api_key, extra_headers=extra_headers)
    request.state.hs_request_context = context
    return context


class VoiceMemoryHttpExtension(HttpExtension):
    """Read-only ASR usage endpoints mounted under ``/ext/voice/v1/...``."""

    def __init__(
        self,
        config: dict[str, str] | None = None,
        *,
        settings: VoiceMemoryConfig | None = None,
    ) -> None:
        super().__init__(dict(config or {}))
        self._settings = settings or load_voice_memory_config()
        self._memory: Any = None
        self._repo: AsrUsageRepository | None = None

    def _get_repository(self, memory: Any) -> AsrUsageRepository:
        if self._repo is None:
            self._repo = AsrUsageRepository(memory=memory, config=self._settings)
        return self._repo

    async def _authorize_bank_usage_read(
        self,
        memory: Any,
        bank_id: str,
        request_context: RequestContext,
    ) -> tuple[str, str, UUID]:
        """Resolve bank alias, authorize tenant + bank read, and resolve the live ``banks.internal_id``."""
        resolve_alias = getattr(memory, "resolve_bank_alias", None)
        canonical_bank_id = (
            await resolve_alias(bank_id, request_context=request_context)
            if callable(resolve_alias)
            else bank_id
        )
        await memory.refuse_knowledge_bank(canonical_bank_id, request_context=request_context)
        if await memory.get_bank_profile(canonical_bank_id, request_context=request_context) is None:
            raise HTTPException(status_code=404, detail=f"Bank '{bank_id}' not found")
        await memory._refuse_bank_wide_if_scoped(
            canonical_bank_id,
            request_context,
            "read the bank's ASR usage",
        )
        tenant_schema = resolve_current_schema_name()
        bank_internal_id = await resolve_bank_internal_id(memory, canonical_bank_id)
        if bank_internal_id is None:
            raise HTTPException(status_code=404, detail=f"Bank '{bank_id}' not found")
        return tenant_schema, canonical_bank_id, bank_internal_id

    def get_router(self, memory: Any) -> APIRouter:
        self._memory = memory
        if self._repo is None:
            self._repo = AsrUsageRepository(memory=memory, config=self._settings)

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
            status: str | None = Query(
                None,
                description="Filter by attempt status (succeeded, failed, in_progress, unknown)",
            ),
            start_date: str | None = Query(None, description="Filter from this ISO datetime (inclusive)"),
            end_date: str | None = Query(None, description="Filter until this ISO datetime (exclusive)"),
            limit: Annotated[
                int,
                Query(ge=1, description="Max items to return. Values above 500 are trimmed to 500."),
                trim_to(500),
            ] = 50,
            offset: int = Query(0, ge=0, description="Offset for pagination"),
        ) -> AsrUsageListResponse:
            try:
                parsed_start = _parse_iso_datetime(start_date, "start_date")
                parsed_end = _parse_iso_datetime(end_date, "end_date")
                tenant_schema, canonical_bank_id, bank_internal_id = await self._authorize_bank_usage_read(
                    memory,
                    bank_id,
                    request_context,
                )
                return await self._get_repository(memory).list_usage(
                    tenant_schema=tenant_schema,
                    bank_id=canonical_bank_id,
                    bank_internal_id=bank_internal_id,
                    provider=provider,
                    model=model,
                    status=status,
                    start_date=parsed_start,
                    end_date=parsed_end,
                    limit=limit,
                    offset=offset,
                )
            except OperationValidationError as exc:
                raise HTTPException(status_code=exc.status_code, detail=exc.reason) from None
            except (AuthenticationError, HTTPException):
                raise
            except Exception as exc:
                logger.exception("Unhandled error in GET /ext/voice/v1/banks/%s/asr-usage", bank_id)
                raise HTTPException(status_code=500, detail="Internal server error") from exc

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
            period: Literal["1d", "7d", "30d"] | None = Query(
                None,
                description="Time period: 1d (by hour), 7d (default), or 30d (by day)",
            ),
            split_by: Literal["model", "provider"] | None = Query(
                None,
                description="Also split each bucket and total by model or provider (returned in `series`)",
            ),
            start_date: str | None = Query(None, description="Custom window start ISO datetime (inclusive)"),
            end_date: str | None = Query(None, description="Custom window end ISO datetime (exclusive)"),
        ) -> AsrUsageStatsResponse:
            try:
                parsed_start = _parse_iso_datetime(start_date, "start_date")
                parsed_end = _parse_iso_datetime(end_date, "end_date")
                if parsed_start is not None or parsed_end is not None:
                    if period is not None:
                        raise HTTPException(
                            status_code=422,
                            detail="Cannot combine custom start_date/end_date with period.",
                        )
                    if parsed_start is not None and parsed_end is not None and parsed_start >= parsed_end:
                        raise HTTPException(
                            status_code=422,
                            detail="start_date must be earlier than end_date.",
                        )
                effective_period: Literal["1d", "7d", "30d"] = period or "7d"
                tenant_schema, canonical_bank_id, bank_internal_id = await self._authorize_bank_usage_read(
                    memory,
                    bank_id,
                    request_context,
                )
                return await self._get_repository(memory).get_usage_stats(
                    tenant_schema=tenant_schema,
                    bank_id=canonical_bank_id,
                    bank_internal_id=bank_internal_id,
                    period=effective_period,
                    split_by=split_by,
                    start_date=parsed_start,
                    end_date=parsed_end,
                )
            except OperationValidationError as exc:
                raise HTTPException(status_code=exc.status_code, detail=exc.reason) from None
            except (AuthenticationError, HTTPException):
                raise
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from None
            except Exception as exc:
                logger.exception("Unhandled error in GET /ext/voice/v1/banks/%s/asr-usage/stats", bank_id)
                raise HTTPException(status_code=500, detail="Internal server error") from exc

        return router

    async def on_startup(self) -> None:
        return None

    async def on_shutdown(self) -> None:
        if self._repo is not None:
            await self._repo.close()
