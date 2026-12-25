"""Rename per-bank policy default from 'auto' to 'inherit'."""

from __future__ import annotations

from alembic import op

revision = "0006_policy_inherit"
down_revision = "0005_active_routes_partial_idx"
branch_labels = None
depends_on = None

_DROP_POLICY_CHECKS_SQL = """
DO $$
DECLARE
    con_name text;
BEGIN
    FOR con_name IN
        SELECT c.conname
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        JOIN pg_attribute a ON a.attrelid = t.oid AND c.conkey = ARRAY[a.attnum]
        WHERE n.nspname = '_omh_pg_bank_sharding'
          AND t.relname = 'bank_storage_routes'
          AND c.contype = 'c'
          AND a.attname = 'policy'
    LOOP
        EXECUTE format(
            'ALTER TABLE _omh_pg_bank_sharding.bank_storage_routes DROP CONSTRAINT %I',
            con_name
        );
    END LOOP;
END $$;
"""


def upgrade() -> None:
    op.execute(_DROP_POLICY_CHECKS_SQL)
    op.execute(
        """
        UPDATE _omh_pg_bank_sharding.bank_storage_routes
           SET policy = 'inherit'
         WHERE policy = 'auto';
        ALTER TABLE _omh_pg_bank_sharding.bank_storage_routes
          ALTER COLUMN policy SET DEFAULT 'inherit',
          ADD CONSTRAINT bank_storage_routes_policy_check
              CHECK (policy IN ('inherit', 'pinned_shared', 'pinned_sharded'));
        """
    )


def downgrade() -> None:
    op.execute(_DROP_POLICY_CHECKS_SQL)
    op.execute(
        """
        UPDATE _omh_pg_bank_sharding.bank_storage_routes
           SET policy = 'auto'
         WHERE policy = 'inherit';
        ALTER TABLE _omh_pg_bank_sharding.bank_storage_routes
          ALTER COLUMN policy SET DEFAULT 'auto',
          ADD CONSTRAINT bank_storage_routes_policy_check
              CHECK (policy IN ('auto', 'pinned_shared', 'pinned_sharded'));
        """
    )
