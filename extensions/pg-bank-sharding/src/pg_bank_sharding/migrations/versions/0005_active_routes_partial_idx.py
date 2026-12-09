"""Add partial index for active promotion recovery and explicit sharding intent."""

from __future__ import annotations

from alembic import op

revision = "0005_active_routes_partial_idx"
down_revision = "0004_pooled_rollover"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute(
            """
            CREATE INDEX CONCURRENTLY IF NOT EXISTS bank_storage_routes_active_work_idx
                ON _omh_pg_bank_sharding.bank_storage_routes (tenant_schema, updated_at)
                WHERE migration_state <> 'idle' OR policy = 'pinned_sharded'
            """
        )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute(
            "DROP INDEX CONCURRENTLY IF EXISTS _omh_pg_bank_sharding.bank_storage_routes_active_work_idx"
        )
