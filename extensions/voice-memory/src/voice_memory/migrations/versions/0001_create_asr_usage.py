"""Create _omh_voice_memory.asr_usage ledger table and indexes."""

from __future__ import annotations

from alembic import op

revision = "0001_create_asr_usage"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS _omh_voice_memory")
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS _omh_voice_memory.asr_usage (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            tenant_schema TEXT NOT NULL,
            bank_id TEXT NOT NULL,
            bank_internal_id UUID NOT NULL,
            provider TEXT NOT NULL,
            model TEXT NOT NULL,
            status TEXT NOT NULL,
            started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            ended_at TIMESTAMPTZ,
            deadline_at TIMESTAMPTZ NOT NULL,
            duration_ms INTEGER,
            input_audio_ms INTEGER NOT NULL,
            provider_audio_ms INTEGER,
            provider_request_id TEXT,
            error_code TEXT,
            error TEXT
        )
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_asr_usage_bank_started
            ON _omh_voice_memory.asr_usage (tenant_schema, bank_internal_id, started_at DESC, id DESC)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_asr_usage_tenant_started
            ON _omh_voice_memory.asr_usage (tenant_schema, started_at DESC, id DESC)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_asr_usage_started
            ON _omh_voice_memory.asr_usage (started_at DESC)
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_asr_usage_in_progress_deadline
            ON _omh_voice_memory.asr_usage (deadline_at) WHERE status = 'in_progress'
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS _omh_voice_memory.asr_usage")
