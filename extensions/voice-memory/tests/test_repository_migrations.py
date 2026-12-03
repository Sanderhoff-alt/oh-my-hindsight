"""PostgreSQL migration and repository tests for voice-memory."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import asyncpg
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import NullPool

from voice_memory.config import VoiceMemoryConfig, compute_deadline_at, load_voice_memory_config
from voice_memory.repository import AsrUsageRepository


def test_voice_memory_config_defaults_and_validation() -> None:
    cfg = load_voice_memory_config({})
    assert (cfg.qianfan_api_key, cfg.qianfan_base_url, cfg.max_audio_seconds, cfg.asr_timeout_seconds, cfg.usage_retention_days, cfg.database_url) == (
        None, "https://aip.baidubce.com", 3600, 600.0, 90, None,
    )

    custom = load_voice_memory_config(
        {
            "EXT_VOICE_MEMORY_QIANFAN_API_KEY": "  bce-v3/abc  ",
            "EXT_VOICE_MEMORY_QIANFAN_BASE_URL": "https://asr.example.com/",
            "EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS": "1800",
            "EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS": "45.5",
            "EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS": "0",
            "EXT_VOICE_MEMORY_DATABASE_URL": "postgresql://localhost/ext",
        }
    )
    assert (custom.qianfan_api_key, custom.qianfan_base_url, custom.max_audio_seconds, custom.asr_timeout_seconds, custom.usage_retention_days, custom.database_url) == (
        "bce-v3/abc", "https://asr.example.com", 1800, 45.5, 0, "postgresql://localhost/ext",
    )

    started = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    assert compute_deadline_at(started, 600.0) == started + timedelta(seconds=760)

    for env, pat in (
        ({"EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS": "0"}, "EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS"),
        ({"EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS": "-1"}, "EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS"),
    ):
        with pytest.raises(ValueError, match=pat):
            load_voice_memory_config(env)


def test_migration_creates_schema_table_indexes_and_version_table(migrated_db_url: str) -> None:
    eng = create_engine(migrated_db_url, poolclass=NullPool)
    try:
        with eng.connect() as conn:
            assert conn.execute(text("SELECT to_regclass('_omh_voice_memory.asr_usage')::text")).scalar() == "_omh_voice_memory.asr_usage"
            assert conn.execute(
                text("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = '_omh_voice_memory' AND table_name = 'asr_usage'")
            ).scalar() == 1
            indexes = set(
                conn.execute(text("SELECT indexname FROM pg_indexes WHERE schemaname = '_omh_voice_memory' AND tablename = 'asr_usage'")).scalars().all()
            )
            assert {
                "idx_asr_usage_bank_started",
                "idx_asr_usage_tenant_started",
                "idx_asr_usage_started",
                "idx_asr_usage_in_progress_deadline",
            }.issubset(indexes)
            assert conn.execute(text("SELECT version_num FROM _omh_voice_memory.alembic_version_ext_voice_memory")).scalars().all() == ["0001_create_asr_usage"]
    finally:
        eng.dispose()


async def test_repository_ledger_lifecycle_isolation_unknown_and_stats(migrated_db_url: str) -> None:
    sa_url = migrated_db_url.replace("postgresql://", "postgresql+asyncpg://", 1)
    repo = AsrUsageRepository(config=VoiceMemoryConfig(database_url=sa_url, usage_retention_days=90))
    now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    bank_internal_a, bank_internal_a_recreated, bank_internal_b = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()

    try:
        u1 = await repo.insert_in_progress(
            tenant_schema="public", bank_id="shared-bank", bank_internal_id=bank_internal_a,
            provider="qianfan", model="qianfan-asr-v1", started_at=now - timedelta(hours=2), deadline_at=now - timedelta(hours=1), input_audio_ms=15000,
        )
        assert await repo.settle_attempt(
            u1, status="succeeded", ended_at=now - timedelta(hours=2) + timedelta(seconds=3), duration_ms=3000, provider_audio_ms=14980, provider_request_id="corpus-1"
        )
        assert not await repo.settle_attempt(u1, status="failed", ended_at=now, duration_ms=9999, error_code="should_not_apply")

        u2 = await repo.insert_in_progress(
            tenant_schema="public", bank_id="shared-bank", bank_internal_id=bank_internal_a,
            provider="qianfan", model="qianfan-asr-v1", started_at=now - timedelta(hours=1), deadline_at=now, input_audio_ms=3000,
        )
        assert await repo.settle_attempt(
            u2, status="failed", ended_at=now - timedelta(hours=1) + timedelta(seconds=1), duration_ms=1000,
            provider_audio_ms=3000, error_code="no_usable_transcript", error="Qianfan returned empty transcript",
        )

        # Stale in_progress -> unknown, plus recreated bank & tenant_acme rows
        for schema, b_int, start_off, dead_off, ms in (
            ("public", bank_internal_a, -30, -5, 20000),
            ("public", bank_internal_a_recreated, -10, 10, 5000),
            ("tenant_acme", bank_internal_b, -10, 10, 7000),
        ):
            await repo.insert_in_progress(
                tenant_schema=schema, bank_id="shared-bank", bank_internal_id=b_int,
                provider="qianfan", model="qianfan-asr-v1", started_at=now + timedelta(minutes=start_off), deadline_at=now + timedelta(minutes=dead_off), input_audio_ms=ms,
            )

        listed = await repo.list_usage(tenant_schema="public", bank_id="shared-bank", bank_internal_id=bank_internal_a, now=now)
        assert (listed.total, listed.retention_days, [i.status for i in listed.items]) == (3, 90, ["unknown", "failed", "succeeded"])

        unknown_only = await repo.list_usage(tenant_schema="public", bank_id="shared-bank", bank_internal_id=bank_internal_a, status="unknown", now=now)
        assert unknown_only.total == 1 and unknown_only.items[0].input_audio_ms == 20000

        recreated = await repo.list_usage(tenant_schema="public", bank_id="shared-bank", bank_internal_id=bank_internal_a_recreated, now=now)
        assert recreated.total == 1 and recreated.items[0].status == "in_progress"

        stats = await repo.get_usage_stats(
            tenant_schema="public", bank_id="shared-bank", bank_internal_id=bank_internal_a, period="1d", split_by="model", now=now
        )
        assert (stats.period, stats.trunc, stats.totals.total) == ("1d", "hour", 3)
        assert stats.totals.statuses == {"succeeded": 1, "failed": 1, "unknown": 1}
        assert (stats.totals.input_audio_ms, stats.totals.provider_audio_ms, stats.totals.provider_duration_count) == (38000, 17980, 2)
        assert stats.totals.series is not None and stats.totals.series["qianfan-asr-v1"].attempts == 3
    finally:
        await repo.close()
        assert repo._owned_pool is None


async def test_repository_shared_pool_and_retention_pruning(migrated_db_url: str) -> None:
    shared_pool = await asyncpg.create_pool(migrated_db_url, min_size=1, max_size=3)
    memory = SimpleNamespace(_pool=shared_pool)
    repo_90 = AsrUsageRepository(memory=memory, config=VoiceMemoryConfig(usage_retention_days=90))
    repo_0 = AsrUsageRepository(memory=memory, config=VoiceMemoryConfig(usage_retention_days=0))

    now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    internal_id = uuid.uuid4()
    try:
        for days_ago, ms in ((95, 1000), (5, 2000)):
            await repo_0.insert_in_progress(
                tenant_schema="public", bank_id="prune-bank", bank_internal_id=internal_id, provider="qianfan", model="qianfan-asr-v1",
                started_at=now - timedelta(days=days_ago), deadline_at=now - timedelta(days=days_ago) + timedelta(minutes=10), input_audio_ms=ms,
            )
        assert repo_0.retention_days is None and await repo_0.prune_expired(now=now) == 0

        for extra_idx in range(3):
            await repo_0.insert_in_progress(
                tenant_schema="public", bank_id="prune-bank", bank_internal_id=internal_id, provider="qianfan", model="qianfan-asr-v1",
                started_at=now - timedelta(days=95, minutes=extra_idx + 1), deadline_at=now - timedelta(days=95), input_audio_ms=1000,
            )

        assert repo_90.retention_days == 90
        assert await repo_90.prune_expired(now=now, batch_size=2, max_batches=1) == 2
        assert await repo_90.prune_expired(now=now, batch_size=2) == 2

        remaining = await repo_90.list_usage(tenant_schema="public", bank_id="prune-bank", bank_internal_id=internal_id, now=now)
        assert remaining.total == 1 and remaining.items[0].input_audio_ms == 2000

        await repo_90.close()
        async with shared_pool.acquire() as conn:
            assert await conn.fetchval("SELECT 1") == 1
    finally:
        await shared_pool.close()
