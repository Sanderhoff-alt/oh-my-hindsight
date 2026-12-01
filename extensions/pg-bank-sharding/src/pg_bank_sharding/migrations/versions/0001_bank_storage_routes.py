"""Create _omh_pg_bank_sharding.bank_storage_routes routing metadata table."""

from __future__ import annotations

from alembic import op

revision = "0001_bank_storage_routes"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS _omh_pg_bank_sharding")
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS _omh_pg_bank_sharding.bank_storage_routes (
            tenant_schema         TEXT NOT NULL,
            bank_id               TEXT NOT NULL,
            backend               TEXT NOT NULL CHECK (backend IN ('shared', 'sharded', 'deleted')),
            table_prefix          TEXT,
            synced_core_revision  TEXT,
            created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (tenant_schema, bank_id),
            UNIQUE (tenant_schema, table_prefix)
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS _omh_pg_bank_sharding.bank_storage_routes")
