"""Dialect ops and backend proxies binding internal SQL table lookups to a shard prefix."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from hindsight_api.engine.db.base import DatabaseBackend, DatabaseConnection
from hindsight_api.engine.db.ops_postgresql import PostgreSQLOps


class ShardedPostgreSQLOps(PostgreSQLOps):
    """``PostgreSQLOps`` subclass resolving internal ``memory_units`` references via ``fq_table``."""

    def __init__(self, fq_table: Callable[[str], str]) -> None:
        super().__init__()
        self._fq_table = fq_table

    def _get_mu_table(self) -> str:
        return self._fq_table("memory_units")

    async def bulk_insert_links(
        self,
        conn: DatabaseConnection,
        table: str,
        sorted_links: list[tuple],
        bank_id: str,
        nil_entity_uuid: str,
        chunk_size: int = 5000,
    ) -> None:
        mu_table = self._fq_table("memory_units")
        from_ids = [lnk[0] for lnk in sorted_links]
        to_ids = [lnk[1] for lnk in sorted_links]
        types = [lnk[2] for lnk in sorted_links]
        weights = [lnk[3] for lnk in sorted_links]
        entity_ids = [lnk[4] for lnk in sorted_links]

        for chunk_start in range(0, len(sorted_links), chunk_size):
            chunk_end = min(chunk_start + chunk_size, len(sorted_links))
            chunk_from = from_ids[chunk_start:chunk_end]
            chunk_to = to_ids[chunk_start:chunk_end]
            referenced = sorted({str(x) for x in chunk_from} | {str(x) for x in chunk_to})
            await conn.execute(
                f"""
                WITH locked AS (
                    SELECT id FROM {mu_table}
                    WHERE id = ANY($7::uuid[])
                    ORDER BY id
                    FOR KEY SHARE
                )
                INSERT INTO {table}
                    (from_unit_id, to_unit_id, link_type, weight, entity_id, bank_id)
                SELECT f, t, tp, w, e, $6
                FROM unnest($1::uuid[], $2::uuid[], $3::text[], $4::float8[], $5::uuid[])
                    AS u(f, t, tp, w, e)
                WHERE f IN (SELECT id FROM locked) AND t IN (SELECT id FROM locked)
                ON CONFLICT (from_unit_id, to_unit_id, link_type,
                             COALESCE(entity_id, '{nil_entity_uuid}'::uuid))
                DO NOTHING
                """,
                chunk_from,
                chunk_to,
                types[chunk_start:chunk_end],
                weights[chunk_start:chunk_end],
                entity_ids[chunk_start:chunk_end],
                bank_id,
                referenced,
                timeout=300,
            )


class ShardedBackendProxy:
    """Backend wrapper overriding ``backend.ops`` with ``ShardedPostgreSQLOps(fq_table)``."""

    def __init__(self, backend: Any, fq_table: Callable[[str], str]) -> None:
        self._backend = backend
        self.ops = ShardedPostgreSQLOps(fq_table)
        # Honor db_utils.acquire_with_retry's proxy contract when wrapping a DatabaseBackend.
        self._wraps_backend = isinstance(backend, DatabaseBackend) or bool(
            getattr(backend, "_wraps_backend", False)
        )

    def __getattr__(self, name: str) -> Any:
        return getattr(self._backend, name)
