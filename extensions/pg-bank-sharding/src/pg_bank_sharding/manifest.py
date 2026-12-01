"""ExtensionPackageManifest definition for pg-bank-sharding."""

from __future__ import annotations

from pathlib import Path

from hindsight_ext_composite.manifest import ExtensionPackageManifest

MIGRATIONS_VERSIONS_DIR = Path(__file__).resolve().parent / "migrations" / "versions"

MANIFEST = ExtensionPackageManifest(
    id="pg_bank_sharding",
    extensions={
        "memories": "pg_bank_sharding:ShardedPostgresMemories",
    },
    migration_schema="_omh_pg_bank_sharding",
    migration_hook="pg_bank_sharding.upgrade:run_migrations_and_sync",
    has_ui=False,
    description="Isolate PostgreSQL STORE_TABLES into per-bank tables inside each tenant schema.",
)
