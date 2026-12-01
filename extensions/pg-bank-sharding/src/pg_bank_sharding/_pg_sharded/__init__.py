"""Minimal sharded SQL adapter reusing pure upstream ``pg/`` modules where possible.

Only the six modules with hardcoded ``fq_store_table`` or internal ``.links``
imports are parameterized here (``entity_resolver``, ``graph``,
``link_expansion``, ``links``, ``recall``, ``writes``), alongside
``ShardedPostgreSQLOps``. Pure upstream ``pg/`` modules are re-exported
directly.
"""

from hindsight_api.engine.memories.pg import (
    admin,
    banks,
    consolidation,
    counts,
    curation,
    documents,
    engine_curation,
    expand,
    reads,
    retain,
    transfer,
)

from . import entity_resolver, graph, link_expansion, links, ops, recall, writes
from .ops import ShardedBackendProxy, ShardedPostgreSQLOps

__all__ = [
    "ShardedBackendProxy",
    "ShardedPostgreSQLOps",
    "admin",
    "banks",
    "consolidation",
    "counts",
    "curation",
    "documents",
    "engine_curation",
    "entity_resolver",
    "expand",
    "graph",
    "link_expansion",
    "links",
    "ops",
    "reads",
    "recall",
    "retain",
    "transfer",
    "writes",
]
