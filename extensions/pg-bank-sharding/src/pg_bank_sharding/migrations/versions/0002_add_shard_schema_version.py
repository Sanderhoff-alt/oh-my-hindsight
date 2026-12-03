"""Add shard_schema_version column to _omh_pg_bank_sharding.bank_storage_routes."""

from __future__ import annotations

from alembic import op

revision = "0002_add_shard_schema_version"
down_revision = "0001_bank_storage_routes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE _omh_pg_bank_sharding.bank_storage_routes
        ADD COLUMN IF NOT EXISTS shard_schema_version INTEGER NOT NULL DEFAULT 0
        """
    )


def downgrade() -> None:
    op.execute(
        """
        ALTER TABLE _omh_pg_bank_sharding.bank_storage_routes
        DROP COLUMN IF EXISTS shard_schema_version
        """
    )
