"""Per-bank PostgreSQL sharding extension for oh-my-hindsight."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pg_bank_sharding.manifest import MANIFEST

if TYPE_CHECKING:
    from pg_bank_sharding.memories import ShardedPostgresMemories

__all__ = ["MANIFEST", "ShardedPostgresMemories"]


def __getattr__(name: str) -> Any:
    # Keep module import lightweight so manifest inspection in minimal Python
    # environments does not require importing hindsight_api eagerly.
    if name == "ShardedPostgresMemories":
        from pg_bank_sharding.memories import ShardedPostgresMemories

        return ShardedPostgresMemories
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
