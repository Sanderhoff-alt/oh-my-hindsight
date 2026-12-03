"""PostgreSQL migration and repository tests for voice-memory."""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Iterator

import asyncpg
import pytest
from hindsight_ext_composite.migrations import run_extension_migrations
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from voice_memory.config import VoiceMemoryConfig, compute_deadline_at, load_voice_memory_config
from voice_memory.migrations import MIGRATION_SCHEMA, MIGRATIONS_VERSIONS_DIR
from voice_memory.repository import AsrUsageRepository


def _create_temp_database(admin_url: str, db_name: str) -> str:
    engine = create_engine(admin_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        with engine.connect() as conn:
            conn.execute(text(f'CREATE DATABASE "{db_name}"'))
    finally:
        engine.dispose()
    return make_url(admin_url).set(database=db_name).render_as_string(hide_password=False)


def _drop_temp_database(admin_url: str, db_name: str) -> None:
    engine = create_engine(admin_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        with engine.connect() as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db_name AND pid <> pg_backend_pid()"
                ),
                {"db_name": db_name},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
    finally:
        engine.dispose()


@pytest.fixture(scope="module")
def pg_server_url() -> Iterator[str]:
    env_url = os.getenv("OMH_TEST_POSTGRES_URL", "").strip()
    if env_url:
        yield env_url
        return

    from hindsight_api.pg0 import EmbeddedPostgres

    pg0 = EmbeddedPostgres(name=f"omh-voice-repo-test-{os.getpid()}")
    url = asyncio.run(pg0.start())
    try:
        yield url
    finally:
        try:
            asyncio.run(pg0.stop())
        finally:
            try:
                pg0._get_pg0().drop()
            except Exception:
                pass


@pytest.fixture
async def migrated_db_url(pg_server_url: str) -> Iterator[str]:
    db_name = f"omh_voice_test_{uuid.uuid4().hex[:12]}"
    db_url = _create_temp_database(pg_server_url, db_name)
    try:
        await run_extension_migrations(
            "voice_memory",
            version_locations=MIGRATIONS_VERSIONS_DIR,
            schema=MIGRATION_SCHEMA,
            database_url=db_url,
        )
        yield db_url
    finally:
        _drop_temp_database(pg_server_url, db_name)


def test_voice_memory_config_defaults_and_validation() -> None:
    cfg = load_voice_memory_config({})
    assert cfg.qianfan_api_key is None
    assert cfg.qianfan_base_url == "https://aip.baidubce.com"
    assert cfg.max_audio_seconds == 3600
    assert cfg.asr_timeout_seconds == 600.0
    assert cfg.usage_retention_days == 90
    assert cfg.database_url is None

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
    assert custom.qianfan_api_key == "bce-v3/abc"
    assert custom.qianfan_base_url == "https://asr.example.com"
    assert custom.max_audio_seconds == 1800
    assert custom.asr_timeout_seconds == 45.5
    assert custom.usage_retention_days == 0
    assert custom.database_url == "postgresql://localhost/ext"

    started = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    # 10s connect + 120s write + 600s read + 30s grace = 760s
    assert compute_deadline_at(started, 600.0) == started + timedelta(seconds=760)

    with pytest.raises(ValueError, match="EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS"):
        load_voice_memory_config({"EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS": "0"})
    with pytest.raises(ValueError, match="EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS"):
        load_voice_memory_config({"EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS": "-1"})


def test_migration_creates_schema_table_indexes_and_version_table(migrated_db_url: str) -> None:
    eng = create_engine(migrated_db_url, poolclass=NullPool)
    try:
        with eng.connect() as conn:
            assert (
                conn.execute(text("SELECT to_regclass('_omh_voice_memory.asr_usage')::text")).scalar()
                == "_omh_voice_memory.asr_usage"
            )
            table_exists = conn.execute(
                text(
                    "SELECT COUNT(*) FROM information_schema.tables "
                    "WHERE table_schema = '_omh_voice_memory' AND table_name = 'asr_usage'"
                )
            ).scalar()
            assert table_exists == 1

            indexes = set(
                conn.execute(
                    text(
                        "SELECT indexname FROM pg_indexes "
                        "WHERE schemaname = '_omh_voice_memory' AND tablename = 'asr_usage'"
                    )
                )
                .scalars()
                .all()
            )
            assert {
                "idx_asr_usage_bank_started",
                "idx_asr_usage_tenant_started",
                "idx_asr_usage_started",
                "idx_asr_usage_in_progress_deadline",
            }.issubset(indexes)

            version = conn.execute(
                text("SELECT version_num FROM _omh_voice_memory.alembic_version_ext_voice_memory")
            ).scalars().all()
            assert version == ["0001_create_asr_usage"]
    finally:
        eng.dispose()


async def test_repository_ledger_lifecycle_isolation_unknown_and_stats(
    migrated_db_url: str,
) -> None:
    sa_url = migrated_db_url.replace("postgresql://", "postgresql+asyncpg://", 1)
    repo = AsrUsageRepository(
        config=VoiceMemoryConfig(
            database_url=sa_url,
            usage_retention_days=90,
        )
    )
    now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    bank_internal_a = uuid.uuid4()
    bank_internal_a_recreated = uuid.uuid4()
    bank_internal_b = uuid.uuid4()

    try:
        # 1. Insert and settle succeeded attempt (records provider_audio_ms + provider_request_id)
        u1 = await repo.insert_in_progress(
            tenant_schema="public",
            bank_id="shared-bank",
            bank_internal_id=bank_internal_a,
            provider="qianfan",
            model="qianfan-asr-v1",
            started_at=now - timedelta(hours=2),
            deadline_at=now - timedelta(hours=1),
            input_audio_ms=15000,
        )
        assert await repo.settle_attempt(
            u1,
            status="succeeded",
            ended_at=now - timedelta(hours=2) + timedelta(seconds=3),
            duration_ms=3000,
            provider_audio_ms=14980,
            provider_request_id="corpus-1",
        )
        # Idempotent second settle does not overwrite terminal row.
        assert not await repo.settle_attempt(
            u1,
            status="failed",
            ended_at=now,
            duration_ms=9999,
            error_code="should_not_apply",
        )

        # 2. Failed attempt still records provider_audio_ms (e.g. silence no_usable_transcript)
        u2 = await repo.insert_in_progress(
            tenant_schema="public",
            bank_id="shared-bank",
            bank_internal_id=bank_internal_a,
            provider="qianfan",
            model="qianfan-asr-v1",
            started_at=now - timedelta(hours=1),
            deadline_at=now,
            input_audio_ms=3000,
        )
        assert await repo.settle_attempt(
            u2,
            status="failed",
            ended_at=now - timedelta(hours=1) + timedelta(seconds=1),
            duration_ms=1000,
            provider_audio_ms=3000,
            error_code="no_usable_transcript",
            error="Qianfan returned empty transcript",
        )

        # 3. Stale in_progress row past deadline_at surfaces as 'unknown'
        await repo.insert_in_progress(
            tenant_schema="public",
            bank_id="shared-bank",
            bank_internal_id=bank_internal_a,
            provider="qianfan",
            model="qianfan-asr-v1",
            started_at=now - timedelta(minutes=30),
            deadline_at=now - timedelta(minutes=5),
            input_audio_ms=20000,
        )

        # 4. Recreated bank with same bank_id but different internal_id + another tenant schema
        await repo.insert_in_progress(
            tenant_schema="public",
            bank_id="shared-bank",
            bank_internal_id=bank_internal_a_recreated,
            provider="qianfan",
            model="qianfan-asr-v1",
            started_at=now - timedelta(minutes=10),
            deadline_at=now + timedelta(minutes=10),
            input_audio_ms=5000,
        )
        await repo.insert_in_progress(
            tenant_schema="tenant_acme",
            bank_id="shared-bank",
            bank_internal_id=bank_internal_b,
            provider="qianfan",
            model="qianfan-asr-v1",
            started_at=now - timedelta(minutes=10),
            deadline_at=now + timedelta(minutes=10),
            input_audio_ms=7000,
        )

        # List isolates by (tenant_schema, bank_internal_id)
        listed = await repo.list_usage(
            tenant_schema="public",
            bank_id="shared-bank",
            bank_internal_id=bank_internal_a,
            now=now,
        )
        assert listed.total == 3
        assert [item.status for item in listed.items] == ["unknown", "failed", "succeeded"]
        assert listed.retention_days == 90

        # Filtering by status='unknown' finds only stale in_progress
        unknown_only = await repo.list_usage(
            tenant_schema="public",
            bank_id="shared-bank",
            bank_internal_id=bank_internal_a,
            status="unknown",
            now=now,
        )
        assert unknown_only.total == 1
        assert unknown_only.items[0].input_audio_ms == 20000

        # Recreated bank does NOT see previous bank instance rows
        recreated = await repo.list_usage(
            tenant_schema="public",
            bank_id="shared-bank",
            bank_internal_id=bank_internal_a_recreated,
            now=now,
        )
        assert recreated.total == 1
        assert recreated.items[0].status == "in_progress"

        # Stats with split_by='model' and totals/buckets
        stats = await repo.get_usage_stats(
            tenant_schema="public",
            bank_id="shared-bank",
            bank_internal_id=bank_internal_a,
            period="1d",
            split_by="model",
            now=now,
        )
        assert stats.period == "1d"
        assert stats.trunc == "hour"
        assert stats.totals.total == 3
        assert stats.totals.statuses == {"succeeded": 1, "failed": 1, "unknown": 1}
        assert stats.totals.input_audio_ms == 38000
        assert stats.totals.provider_audio_ms == 17980
        assert stats.totals.provider_duration_count == 2
        assert stats.totals.series is not None
        assert stats.totals.series["qianfan-asr-v1"].attempts == 3
    finally:
        await repo.close()
        assert repo._owned_pool is None


async def test_repository_shared_pool_and_retention_pruning(migrated_db_url: str) -> None:
    shared_pool = await asyncpg.create_pool(migrated_db_url, min_size=1, max_size=3)

    class _FakeMemory:
        def __init__(self, pool: asyncpg.Pool) -> None:
            self._pool = pool

    memory = _FakeMemory(shared_pool)
    repo_90 = AsrUsageRepository(memory=memory, config=VoiceMemoryConfig(usage_retention_days=90))
    repo_0 = AsrUsageRepository(memory=memory, config=VoiceMemoryConfig(usage_retention_days=0))

    now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    internal_id = uuid.uuid4()
    try:
        # Old row (95 days ago) vs recent row (5 days ago)
        await repo_0.insert_in_progress(
            tenant_schema="public",
            bank_id="prune-bank",
            bank_internal_id=internal_id,
            provider="qianfan",
            model="qianfan-asr-v1",
            started_at=now - timedelta(days=95),
            deadline_at=now - timedelta(days=95) + timedelta(minutes=10),
            input_audio_ms=1000,
        )
        await repo_0.insert_in_progress(
            tenant_schema="public",
            bank_id="prune-bank",
            bank_internal_id=internal_id,
            provider="qianfan",
            model="qianfan-asr-v1",
            started_at=now - timedelta(days=5),
            deadline_at=now - timedelta(days=5) + timedelta(minutes=10),
            input_audio_ms=2000,
        )

        # retention_days=0 disables pruning and sets retention_days=None
        assert repo_0.retention_days is None
        assert await repo_0.prune_expired(now=now) == 0

        # retention_days=90 deletes expired rows in bounded batches
        for extra_idx in range(3):
            await repo_0.insert_in_progress(
                tenant_schema="public",
                bank_id="prune-bank",
                bank_internal_id=internal_id,
                provider="qianfan",
                model="qianfan-asr-v1",
                started_at=now - timedelta(days=95, minutes=extra_idx + 1),
                deadline_at=now - timedelta(days=95),
                input_audio_ms=1000,
            )

        assert repo_90.retention_days == 90
        first_batch = await repo_90.prune_expired(now=now, batch_size=2, max_batches=1)
        assert first_batch == 2
        rest = await repo_90.prune_expired(now=now, batch_size=2)
        assert rest == 2

        remaining = await repo_90.list_usage(
            tenant_schema="public",
            bank_id="prune-bank",
            bank_internal_id=internal_id,
            now=now,
        )
        assert remaining.total == 1
        assert remaining.items[0].input_audio_ms == 2000

        # close() on shared pool must NOT close memory._pool
        await repo_90.close()
        async with shared_pool.acquire() as conn:
            assert await conn.fetchval("SELECT 1") == 1
    finally:
        await shared_pool.close()
