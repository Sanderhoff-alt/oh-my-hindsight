"""Add storage_buckets and pooled rollover route schema extensions."""

from __future__ import annotations

from alembic import op

revision = "0004_pooled_rollover"
down_revision = "0003_online_promotion"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS _omh_pg_bank_sharding.storage_buckets (
            tenant_schema         TEXT NOT NULL,
            table_prefix          TEXT NOT NULL,
            state                 TEXT NOT NULL CHECK (state IN ('active', 'sealed', 'dropping', 'dropped')),
            synced_core_revision  TEXT,
            shard_schema_version  INTEGER NOT NULL DEFAULT 0,
            created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
            sealed_at             TIMESTAMPTZ,
            dropped_at            TIMESTAMPTZ,
            PRIMARY KEY (tenant_schema, table_prefix)
        );
        CREATE UNIQUE INDEX IF NOT EXISTS storage_buckets_one_active_per_tenant
            ON _omh_pg_bank_sharding.storage_buckets (tenant_schema)
            WHERE state = 'active';
        """
    )

    op.execute(
        """
        DO $$
        DECLARE
            rec RECORD;
        BEGIN
            FOR rec IN
                SELECT c.conname
                FROM pg_constraint c
                JOIN pg_class t ON t.oid = c.conrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = '_omh_pg_bank_sharding'
                  AND t.relname = 'bank_storage_routes'
                  AND (
                      (c.contype = 'c' AND pg_get_constraintdef(c.oid) LIKE '%backend%'
                       AND pg_get_constraintdef(c.oid) LIKE '%sharded%')
                      OR (
                          c.contype = 'u'
                          AND c.conname <> 'promotion_prefix_unique'
                          AND (
                              SELECT array_agg(a.attname ORDER BY k.ord)::text[]
                              FROM unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
                              JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
                          ) = ARRAY['tenant_schema', 'table_prefix']::text[]
                      )
                  )
            LOOP
                EXECUTE format(
                    'ALTER TABLE _omh_pg_bank_sharding.bank_storage_routes DROP CONSTRAINT %I',
                    rec.conname
                );
            END LOOP;
        END $$;
        """
    )

    op.execute(
        """
        ALTER TABLE _omh_pg_bank_sharding.bank_storage_routes
            ADD CONSTRAINT bank_storage_routes_backend_check
                CHECK (backend IN ('shared', 'pooled', 'sharded', 'deleted')),
            ADD COLUMN IF NOT EXISTS promotion_source_prefix TEXT;

        CREATE UNIQUE INDEX IF NOT EXISTS bank_storage_routes_dedicated_prefix_unique
            ON _omh_pg_bank_sharding.bank_storage_routes (tenant_schema, table_prefix)
            WHERE backend = 'sharded' AND table_prefix IS NOT NULL;

        DROP INDEX IF EXISTS _omh_pg_bank_sharding.bank_storage_reserved_prefix;
        CREATE UNIQUE INDEX bank_storage_reserved_prefix
            ON _omh_pg_bank_sharding.bank_storage_routes
            (tenant_schema, COALESCE(CASE WHEN backend = 'sharded' THEN table_prefix END, promotion_prefix))
            WHERE COALESCE(CASE WHEN backend = 'sharded' THEN table_prefix END, promotion_prefix) IS NOT NULL;

        CREATE INDEX IF NOT EXISTS bank_storage_routes_pool_members_idx
            ON _omh_pg_bank_sharding.bank_storage_routes (tenant_schema, table_prefix, bank_id)
            WHERE backend IN ('shared', 'pooled');

        CREATE INDEX IF NOT EXISTS bank_storage_routes_promo_src_idx
            ON _omh_pg_bank_sharding.bank_storage_routes (tenant_schema, promotion_source_prefix)
            WHERE promotion_source_prefix IS NOT NULL;
        """
    )


def downgrade() -> None:
    op.execute(
        """
        DROP INDEX IF EXISTS _omh_pg_bank_sharding.bank_storage_routes_promo_src_idx;
        DROP INDEX IF EXISTS _omh_pg_bank_sharding.bank_storage_routes_pool_members_idx;
        DROP INDEX IF EXISTS _omh_pg_bank_sharding.bank_storage_routes_dedicated_prefix_unique;
        DROP INDEX IF EXISTS _omh_pg_bank_sharding.bank_storage_reserved_prefix;

        ALTER TABLE _omh_pg_bank_sharding.bank_storage_routes
            DROP COLUMN IF EXISTS promotion_source_prefix,
            DROP CONSTRAINT IF EXISTS bank_storage_routes_backend_check;

        ALTER TABLE _omh_pg_bank_sharding.bank_storage_routes
            ADD CONSTRAINT bank_storage_routes_backend_check
                CHECK (backend IN ('shared', 'sharded', 'deleted')),
            ADD CONSTRAINT bank_storage_routes_tenant_schema_table_prefix_key
                UNIQUE (tenant_schema, table_prefix);

        CREATE UNIQUE INDEX bank_storage_reserved_prefix
            ON _omh_pg_bank_sharding.bank_storage_routes
            (tenant_schema, COALESCE(table_prefix, promotion_prefix))
            WHERE COALESCE(table_prefix, promotion_prefix) IS NOT NULL;

        DROP INDEX IF EXISTS _omh_pg_bank_sharding.storage_buckets_one_active_per_tenant;
        DROP TABLE IF EXISTS _omh_pg_bank_sharding.storage_buckets;
        """
    )
