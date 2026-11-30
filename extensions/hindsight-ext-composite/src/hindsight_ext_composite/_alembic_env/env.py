"""Alembic environment for self-managed PostgreSQL extension migrations."""

from __future__ import annotations

from alembic import context
from sqlalchemy import engine_from_config, pool, text

config = context.config


def run_migrations_offline() -> None:
    url = config.get_main_option("sqlalchemy.url")
    version_table = config.get_main_option("omh.version_table")
    target_schema = config.get_main_option("omh.target_schema") or None

    context_opts: dict[str, object] = {
        "url": url,
        "target_metadata": None,
        "literal_binds": True,
        "dialect_opts": {"paramstyle": "named"},
    }
    if version_table:
        context_opts["version_table"] = version_table
    if target_schema:
        context_opts["version_table_schema"] = target_schema

    context.configure(**context_opts)
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    version_table = config.get_main_option("omh.version_table")
    target_schema = config.get_main_option("omh.target_schema") or None

    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    with connectable.connect() as connection:
        connection.execute(text("SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE"))
        connection.commit()
        if target_schema:
            safe_schema = target_schema.replace('"', '""')
            connection.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{safe_schema}"'))
            connection.execute(text(f'SET search_path TO "{safe_schema}", public'))
            connection.commit()

        context_opts: dict[str, object] = {
            "connection": connection,
            "target_metadata": None,
        }
        if version_table:
            context_opts["version_table"] = version_table
        if target_schema:
            context_opts["version_table_schema"] = target_schema
            context_opts["include_schemas"] = True

        context.configure(**context_opts)
        with context.begin_transaction():
            context.run_migrations()
        connection.commit()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
