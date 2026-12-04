"""Expand routes with durable one-way promotion state and pending dirty keys."""
from alembic import op

revision = '0003_online_promotion'
down_revision = '0002_add_shard_schema_version'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
    ALTER TABLE _omh_pg_bank_sharding.bank_storage_routes
      ADD COLUMN policy TEXT NOT NULL DEFAULT 'auto' CHECK (policy IN ('auto','pinned_shared','pinned_sharded')),
      ADD COLUMN migration_state TEXT NOT NULL DEFAULT 'idle' CHECK (migration_state IN
        ('idle','preparing','backfilling','catching_up','cutting_over','cleaning_up','failed')),
      ADD COLUMN promotion_prefix TEXT,
      ADD COLUMN attempt_id TEXT,
      ADD COLUMN capture_ready BOOLEAN NOT NULL DEFAULT false,
      ADD COLUMN progress JSONB NOT NULL DEFAULT '{}',
      ADD COLUMN retry_after TIMESTAMPTZ,
      ADD COLUMN last_error TEXT,
      ADD COLUMN updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
      ADD COLUMN threshold_samples INTEGER NOT NULL DEFAULT 0,
      ADD COLUMN sampled_at TIMESTAMPTZ,
      ADD CONSTRAINT promotion_prefix_unique UNIQUE (tenant_schema, promotion_prefix);
    CREATE UNIQUE INDEX bank_storage_reserved_prefix ON _omh_pg_bank_sharding.bank_storage_routes
      (tenant_schema,COALESCE(table_prefix,promotion_prefix))
      WHERE COALESCE(table_prefix,promotion_prefix) IS NOT NULL;
    CREATE TABLE _omh_pg_bank_sharding.promotion_deltas (
      delta_id BIGSERIAL PRIMARY KEY,
      tenant_schema TEXT NOT NULL, bank_id TEXT NOT NULL, attempt_id TEXT NOT NULL,
      table_name TEXT NOT NULL, op CHAR(1) NOT NULL CHECK (op IN ('I','U','D')),
      row_pk JSONB NOT NULL
    );
    CREATE INDEX promotion_deltas_attribution ON _omh_pg_bank_sharding.promotion_deltas
      (tenant_schema,table_name,row_pk);
    CREATE INDEX promotion_deltas_pending ON _omh_pg_bank_sharding.promotion_deltas
      (tenant_schema, bank_id, attempt_id, delta_id);
    """)


def downgrade() -> None:
    op.execute('DROP TABLE IF EXISTS _omh_pg_bank_sharding.promotion_deltas')
    op.execute('DROP INDEX IF EXISTS _omh_pg_bank_sharding.bank_storage_reserved_prefix')
    for name in ('policy','migration_state','promotion_prefix','attempt_id','capture_ready','progress',
                 'retry_after','last_error','updated_at','threshold_samples','sampled_at'):
        op.execute(f'ALTER TABLE _omh_pg_bank_sharding.bank_storage_routes DROP COLUMN IF EXISTS {name}')
