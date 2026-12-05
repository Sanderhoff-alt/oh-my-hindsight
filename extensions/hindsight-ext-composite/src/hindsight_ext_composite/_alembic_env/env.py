"""Alembic environment for self-managed PostgreSQL extension migrations."""

from __future__ import annotations

from typing import Any

from alembic import context
from sqlalchemy import engine_from_config, pool, text

config = context.config


def _base_opts(*, include_schemas: bool = False) -> tuple[str | None, dict[str, Any]]:
    version_table = config.get_main_option("omh.version_table")
    target_schema = config.get_main_option("omh.target_schema") or None
    opts: dict[str, Any] = {"target_metadata": None}
    if version_table:
        opts["version_table"] = version_table
    if target_schema:
        opts["version_table_schema"] = target_schema
        if include_schemas:
            opts["include_schemas"] = True
    return target_schema, opts


def run_migrations_offline() -> None:
    _, opts = _base_opts()
    context.configure(url=config.get_main_option("sqlalchemy.url"), literal_binds=True, dialect_opts={"paramstyle": "named"}, **opts)
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    target_schema, opts = _base_opts(include_schemas=True)
    connectable = engine_from_config(config.get_section(config.config_ini_section, {}), prefix="sqlalchemy.", poolclass=pool.NullPool)
    with connectable.connect() as connection:
        connection.execute(text("SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE"))
        connection.commit()
        if target_schema:
            safe_schema = target_schema.replace('"', '""')
            connection.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{safe_schema}"'))
            connection.execute(text(f'SET search_path TO "{safe_schema}", public'))
            connection.commit()
        context.configure(connection=connection, **opts)
        with context.begin_transaction():
            context.run_migrations()
        connection.commit()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
