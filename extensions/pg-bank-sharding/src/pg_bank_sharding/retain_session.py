"""Transactional retain session and write helpers for sharded PostgreSQL banks."""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from hindsight_api.config import get_config
from hindsight_api.engine.chunk_ids import build_chunk_id
from hindsight_api.engine.db.ops_postgresql import pg_search_vector_expr
from hindsight_api.engine.db_utils import acquire_with_retry
from hindsight_api.engine.memories.base import (
    DOC_META_ATTACHMENT_FILENAMES,
    DOC_META_FILE_STORAGE_KEY,
    DOC_META_RETAIN_PARAMS,
    RetainDocumentPart,
    RetainResult,
    RetainSession,
    StoreWriteConflict,
)
from hindsight_api.engine.retain.fact_extraction import _sanitize_text
from hindsight_api.engine.retain.types import embedding_to_pgvector

from pg_bank_sharding._pg_sharded import graph as sharded_graph
from pg_bank_sharding._pg_sharded import links as sharded_links
from pg_bank_sharding._pg_sharded import writes as sharded_writes
from pg_bank_sharding._pg_sharded.entity_resolver import EntityResolver
from pg_bank_sharding._pg_sharded.ops import ShardedBackendProxy, ShardedPostgreSQLOps

logger = logging.getLogger(__name__)


@dataclass
class _DocAccumulator:
    document_id: str
    document_body: str | None = None
    content_hash: str = ""
    tags: list[str] = field(default_factory=list)
    tags_explicit: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)
    chunks_by_index: dict[int, str] = field(default_factory=dict)
    facts: list[Any] = field(default_factory=list)
    entity_names: dict[str, list[str]] = field(default_factory=dict)
    exact_entity_names: dict[str, list[str]] = field(default_factory=dict)
    replace_chunk_ids: list[str] | None = None
    expect_content_hash: str | None = None
    has_chunk_payload: bool = False


def parse_document_metadata(metadata: dict[str, Any] | None) -> tuple[dict | None, dict[str, str], str | None]:
    """Decode ``retain_params``, ``attachment_filenames``, and ``file_storage_key`` from a metadata map."""
    if not metadata:
        return None, {}, None
    retain_params: dict | None = None
    raw_rp = metadata.get(DOC_META_RETAIN_PARAMS)
    if raw_rp:
        try:
            decoded = json.loads(raw_rp) if isinstance(raw_rp, str) else raw_rp
            if isinstance(decoded, dict):
                retain_params = decoded
        except ValueError:
            retain_params = None

    attachment_filenames: dict[str, str] = {}
    raw_af = metadata.get(DOC_META_ATTACHMENT_FILENAMES)
    if raw_af:
        try:
            decoded_af = json.loads(raw_af) if isinstance(raw_af, str) else raw_af
            if isinstance(decoded_af, dict):
                attachment_filenames = {str(k): str(v) for k, v in decoded_af.items() if k and v}
        except ValueError:
            attachment_filenames = {}

    file_storage_key = metadata.get(DOC_META_FILE_STORAGE_KEY)
    return retain_params, attachment_filenames, str(file_storage_key) if file_storage_key else None


def encode_document_metadata(
    retain_params: Any,
    attachment_filenames: dict[str, str] | None = None,
    file_storage_key: str | None = None,
) -> dict[str, str]:
    """Encode stored document attributes into the metadata map contract."""
    out: dict[str, str] = {}
    if isinstance(retain_params, str):
        try:
            retain_params = json.loads(retain_params)
        except ValueError:
            retain_params = None
    if retain_params:
        out[DOC_META_RETAIN_PARAMS] = json.dumps(retain_params)
    if attachment_filenames:
        out[DOC_META_ATTACHMENT_FILENAMES] = json.dumps(attachment_filenames, sort_keys=True)
    if file_storage_key:
        out[DOC_META_FILE_STORAGE_KEY] = file_storage_key
    return out


_ATTACHMENT_FILENAMES_META_KEY = "__omh_attachment_filenames"


def pack_stored_retain_params(
    retain_params: dict | None,
    attachment_filenames: dict[str, str] | None = None,
) -> str | None:
    """Serialize ``retain_params`` plus sharded ``attachment_filenames`` for ``documents.retain_params``."""
    packed = dict(retain_params) if retain_params else {}
    if attachment_filenames:
        clean_names = {str(k): str(v) for k, v in attachment_filenames.items() if k and v}
        if clean_names:
            packed[_ATTACHMENT_FILENAMES_META_KEY] = clean_names
    return json.dumps(packed) if packed else None


def unpack_stored_retain_params(raw_retain_params: Any) -> tuple[Any, dict[str, str]]:
    """Separate public ``retain_params`` from internal ``attachment_filenames`` read from ``documents``."""
    if not raw_retain_params:
        return None, {}
    if isinstance(raw_retain_params, str):
        try:
            decoded = json.loads(raw_retain_params)
        except ValueError:
            return raw_retain_params, {}
        parsed = dict(decoded) if isinstance(decoded, dict) else None
    elif isinstance(raw_retain_params, dict):
        parsed = dict(raw_retain_params)
    else:
        return raw_retain_params, {}
    if parsed is None:
        return raw_retain_params, {}
    raw_names = parsed.pop(_ATTACHMENT_FILENAMES_META_KEY, None)
    names = (
        {str(k): str(v) for k, v in raw_names.items() if k and v}
        if isinstance(raw_names, dict)
        else {}
    )
    if not parsed:
        return None, names
    return (json.dumps(parsed) if isinstance(raw_retain_params, str) else parsed), names


async def resolve_exact_entities(
    conn: Any,
    fq_table: Callable[[str], str],
    bank_id: str,
    names: Sequence[str],
) -> tuple[dict[str, str], int]:
    """Resolve entity names by exact case-insensitive match or mint without fuzzy merging."""
    unique_names: list[str] = []
    seen_lower: set[str] = set()
    for name in names:
        clean = str(name).strip()
        low = clean.lower()
        if clean and low not in seen_lower:
            seen_lower.add(low)
            unique_names.append(clean)
    if not unique_names:
        return {}, 0

    entities_table = fq_table("entities")
    existing_rows = await conn.fetch(
        f"""
        SELECT id, LOWER(canonical_name) AS name_lower
        FROM {entities_table}
        WHERE bank_id = $1 AND LOWER(canonical_name) = ANY($2::text[])
        """,
        bank_id,
        [n.lower() for n in unique_names],
    )
    id_by_lower: dict[str, str] = {r["name_lower"]: str(r["id"]) for r in existing_rows}

    missing = [n for n in unique_names if n.lower() not in id_by_lower]
    minted = 0
    if missing:
        inserted_rows = await conn.fetch(
            f"""
            INSERT INTO {entities_table} (bank_id, canonical_name, metadata, mention_count)
            SELECT $1, u.name, '{{}}'::jsonb, 0
            FROM unnest($2::text[]) AS u(name)
            ON CONFLICT (bank_id, LOWER(canonical_name)) DO NOTHING
            RETURNING id, LOWER(canonical_name) AS name_lower
            """,
            bank_id,
            missing,
        )
        for row in inserted_rows:
            id_by_lower[row["name_lower"]] = str(row["id"])
            minted += 1

        still_missing = [n.lower() for n in missing if n.lower() not in id_by_lower]
        if still_missing:
            reread_rows = await conn.fetch(
                f"""
                SELECT id, LOWER(canonical_name) AS name_lower
                FROM {entities_table}
                WHERE bank_id = $1 AND LOWER(canonical_name) = ANY($2::text[])
                """,
                bank_id,
                still_missing,
            )
            for row in reread_rows:
                id_by_lower[row["name_lower"]] = str(row["id"])

    return id_by_lower, minted


async def _insert_facts_with_ids(
    *,
    conn: Any,
    fq_table: Callable[[str], str],
    bank_id: str,
    facts: list[Any],
    default_document_id: str | None = None,
) -> list[str]:
    """Insert ``FactRecord`` or ``ProcessedFact`` rows preserving caller-assigned ``unit_id``s."""
    if not facts:
        return []

    unit_uuids: list[uuid.UUID] = []
    fact_texts: list[str] = []
    embeddings: list[str] = []
    event_dates: list[Any] = []
    occurred_starts: list[Any] = []
    occurred_ends: list[Any] = []
    mentioned_ats: list[Any] = []
    contexts: list[str] = []
    fact_types: list[str] = []
    metadata_jsons: list[str] = []
    chunk_ids: list[str | None] = []
    document_ids: list[str | None] = []
    tags_list: list[str] = []
    observation_scopes_list: list[str | None] = []
    text_signals_list: list[str | None] = []
    attachment_ids_list: list[str] = []
    proof_counts: list[int] = []
    source_ids_jsons: list[str | None] = []

    for fact in facts:
        raw_id = getattr(fact, "unit_id", None)
        uid = uuid.UUID(str(raw_id)) if raw_id else uuid.uuid4()
        unit_uuids.append(uid)

        raw_text = getattr(fact, "text", None)
        if raw_text is None:
            raw_text = getattr(fact, "fact_text", "")
        fact_texts.append(_sanitize_text(raw_text) or "")
        embeddings.append(embedding_to_pgvector(fact.embedding))

        occ_start = getattr(fact, "occurred_start", None)
        occ_end = getattr(fact, "occurred_end", None)
        ment_at = getattr(fact, "mentioned_at", None)
        ev_date = getattr(fact, "event_date", None)
        if ev_date is None:
            ev_date = occ_start if occ_start is not None else ment_at
        if ev_date is None:
            ev_date = datetime.now(UTC)

        event_dates.append(ev_date)
        occurred_starts.append(occ_start)
        occurred_ends.append(occ_end)
        mentioned_ats.append(ment_at)
        contexts.append(_sanitize_text(getattr(fact, "context", None)) or "")
        fact_types.append(getattr(fact, "fact_type", "world") or "world")
        metadata_jsons.append(json.dumps(getattr(fact, "metadata", None) or {}))
        chunk_ids.append(getattr(fact, "chunk_id", None))
        document_ids.append(getattr(fact, "document_id", None) or default_document_id)
        tags_list.append(json.dumps(list(getattr(fact, "tags", None) or [])))

        scopes = getattr(fact, "observation_scopes", None)
        observation_scopes_list.append(json.dumps(scopes) if scopes is not None else None)
        text_signals_list.append(getattr(fact, "text_signals", None))
        att_ids = list(dict.fromkeys(getattr(fact, "attachment_ids", None) or []))
        attachment_ids_list.append(json.dumps(att_ids))
        proof_counts.append(int(getattr(fact, "proof_count", 1) or 1))
        src_ids = getattr(fact, "source_memory_ids", None) or []
        source_ids_jsons.append(json.dumps([str(s) for s in src_ids]) if src_ids else None)

    config = get_config()
    sv_expr = pg_search_vector_expr(config)
    sv_insert_col = ", search_vector" if sv_expr else ""
    sv_select_val = f", {sv_expr}" if sv_expr else ""

    mu_table = fq_table("memory_units")
    rows = await conn.fetch(
        f"""
        WITH input_data AS (
            SELECT * FROM unnest(
                $2::uuid[], $3::text[], $4::vector[], $5::timestamptz[], $6::timestamptz[],
                $7::timestamptz[], $8::timestamptz[], $9::text[], $10::text[], $11::jsonb[],
                $12::text[], $13::text[], $14::jsonb[], $15::jsonb[], $16::text[], $17::jsonb[],
                $18::int[], $19::jsonb[]
            ) AS t(
                id, text, embedding, event_date, occurred_start, occurred_end, mentioned_at,
                context, fact_type, metadata, chunk_id, document_id, tags_json,
                observation_scopes_json, text_signals, attachment_ids_json, proof_count,
                source_ids_json
            )
        )
        INSERT INTO {mu_table} (
            id, bank_id, text, embedding, event_date, occurred_start, occurred_end, mentioned_at,
            context, fact_type, metadata, chunk_id, document_id, tags,
            observation_scopes, text_signals, attachment_ids, proof_count, source_memory_ids{sv_insert_col}
        )
        SELECT
            id,
            $1,
            text, embedding, event_date, occurred_start, occurred_end, mentioned_at,
            context, fact_type, metadata, chunk_id, document_id,
            COALESCE(
                (SELECT array_agg(elem) FROM jsonb_array_elements_text(tags_json) AS elem),
                '{{}}'::varchar[]
            ),
            observation_scopes_json,
            text_signals,
            COALESCE(
                (SELECT array_agg(elem) FROM jsonb_array_elements_text(attachment_ids_json) AS elem),
                '{{}}'::text[]
            ),
            proof_count,
            CASE WHEN source_ids_json IS NULL THEN NULL ELSE COALESCE(
                (SELECT array_agg(elem::uuid) FROM jsonb_array_elements_text(source_ids_json) AS elem),
                '{{}}'::uuid[]
            ) END{sv_select_val}
        FROM input_data
        RETURNING id
        """,
        bank_id,
        unit_uuids,
        fact_texts,
        embeddings,
        event_dates,
        occurred_starts,
        occurred_ends,
        mentioned_ats,
        contexts,
        fact_types,
        metadata_jsons,
        chunk_ids,
        document_ids,
        tags_list,
        observation_scopes_list,
        text_signals_list,
        attachment_ids_list,
        proof_counts,
        source_ids_jsons,
    )
    return [str(r["id"]) for r in rows]


async def delete_units_with_cleanup(
    conn: Any,
    ops: ShardedPostgreSQLOps,
    fq_table: Callable[[str], str],
    bank_id: str,
    unit_ids: list[str],
    *,
    cleanup_observations: bool = True,
) -> int:
    """Delete ``unit_ids`` with full observation, relink, entity-prune, and link-lock cleanup."""
    if not unit_ids:
        return 0
    if cleanup_observations:
        await sharded_writes.delete_stale_observations(
            conn=conn, ops=ops, fq_table=fq_table, bank_id=bank_id, fact_ids=unit_ids
        )
    await sharded_graph.enqueue_relink_victims(
        conn=conn, fq_table=fq_table, bank_id=bank_id, affected_unit_ids=unit_ids
    )
    await sharded_graph.enqueue_entity_prune_candidates(
        conn=conn, fq_table=fq_table, bank_id=bank_id, affected_unit_ids=unit_ids
    )
    await ops.delete_unit_links(conn, fq_table("memory_links"), bank_id, [str(uid) for uid in unit_ids])
    await conn.execute(
        f"DELETE FROM {fq_table('memory_units')} WHERE bank_id = $1 AND id = ANY($2::uuid[])",
        bank_id,
        [uuid.UUID(str(uid)) for uid in unit_ids],
    )
    return len(unit_ids)


async def delete_document_with_cleanup(
    conn: Any,
    ops: ShardedPostgreSQLOps,
    fq_table: Callable[[str], str],
    bank_id: str,
    document_id: str,
) -> int:
    """Delete all memory_units of ``document_id`` while running full observation/graph/entity cleanup."""
    rows = await conn.fetch(
        f"SELECT id::text AS id FROM {fq_table('memory_units')} WHERE bank_id = $1 AND document_id = $2 ORDER BY created_at",
        bank_id,
        document_id,
    )
    unit_ids = [r["id"] for r in rows]
    return await delete_units_with_cleanup(conn, ops, fq_table, bank_id, unit_ids, cleanup_observations=True)


async def _delete_units_for_chunks(
    conn: Any,
    ops: ShardedPostgreSQLOps,
    fq_table: Callable[[str], str],
    bank_id: str,
    chunk_ids: list[str],
    *,
    delete_chunks: bool = True,
) -> None:
    if not chunk_ids:
        return
    rows = await conn.fetch(
        f"SELECT id::text AS id FROM {fq_table('memory_units')} "
        "WHERE bank_id = $1 AND chunk_id = ANY($2::text[]) AND fact_type IN ('experience', 'world')",
        bank_id,
        chunk_ids,
    )
    await delete_units_with_cleanup(conn, ops, fq_table, bank_id, [r["id"] for r in rows], cleanup_observations=True)
    if delete_chunks:
        await conn.execute(
            f"DELETE FROM {fq_table('chunks')} WHERE bank_id = $1 AND chunk_id = ANY($2::text[])",
            bank_id,
            chunk_ids,
        )


async def persist_sharded_facts(
    *,
    conn: Any,
    proxy: ShardedBackendProxy,
    fq_table: Callable[[str], str],
    bank_id: str,
    facts: list[Any],
    document_id: str | None = None,
    unit_entity_names: dict[str, list[str]] | None = None,
    unit_exact_entity_names: dict[str, list[str]] | None = None,
    entity_lookup: str = "full",
    create_semantic_and_temporal_links: bool = True,
    ann_links: list[tuple] | None = None,
) -> tuple[list[str], int]:
    """Write facts, entities, postings, and graph links inside the active shard transaction."""
    if not facts:
        return [], 0

    ops = proxy.ops
    inserted_ids = await _insert_facts_with_ids(
        conn=conn, fq_table=fq_table, bank_id=bank_id, facts=facts, default_document_id=document_id
    )

    entities_table = fq_table("entities")
    before_entity_count = int(
        await conn.fetchval(f"SELECT COUNT(*) FROM {entities_table} WHERE bank_id = $1", bank_id) or 0
    )

    unit_id_to_fact = {uid: fact for uid, fact in zip(inserted_ids, facts, strict=True)}
    unit_entity_pairs: list[tuple[str, str, datetime | None]] = []

    exact_names_map = unit_exact_entity_names or {}
    fuzzy_names_map = unit_entity_names or {}

    exact_to_resolve: list[tuple[str, str, datetime | None]] = []
    fuzzy_inputs: list[tuple[str, str, datetime | None]] = []

    for uid in inserted_ids:
        fact = unit_id_to_fact[uid]
        ev_date = getattr(fact, "occurred_start", None) or getattr(fact, "event_date", None)
        exact_set = {n.strip().lower() for n in exact_names_map.get(uid, []) if n and n.strip()}
        all_names = list(fuzzy_names_map.get(uid, []))
        # Include any pre-attached entity_ids directly without re-resolving
        for eid in getattr(fact, "entity_ids", None) or []:
            unit_entity_pairs.append((uid, str(eid), ev_date))
        for raw_name in all_names:
            clean = str(raw_name).strip()
            if not clean:
                continue
            if clean.lower() in exact_set:
                exact_to_resolve.append((uid, clean, ev_date))
            else:
                fuzzy_inputs.append((uid, clean, ev_date))
        for raw_exact in exact_names_map.get(uid, []):
            clean = str(raw_exact).strip()
            if clean and not any(n.strip().lower() == clean.lower() for n in all_names):
                exact_to_resolve.append((uid, clean, ev_date))

    if exact_to_resolve:
        exact_id_map, _ = await resolve_exact_entities(
            conn, fq_table, bank_id, [name for _uid, name, _dt in exact_to_resolve]
        )
        for uid, name, ev_date in exact_to_resolve:
            eid = exact_id_map.get(name.lower())
            if eid:
                unit_entity_pairs.append((uid, eid, ev_date))

    resolver = EntityResolver(proxy, entity_lookup=entity_lookup, fq_table=fq_table)
    if fuzzy_inputs:
        # Deduplicate inputs per (uid, lower_name) while preserving resolver context
        dedup_inputs: list[tuple[str, str, datetime | None]] = []
        seen_pair: set[tuple[str, str]] = set()
        entities_data: list[dict[str, Any]] = []
        for uid, name, ev_date in fuzzy_inputs:
            k = (uid, name.lower())
            if k in seen_pair:
                continue
            seen_pair.add(k)
            dedup_inputs.append((uid, name, ev_date))
            entities_data.append({"text": name, "event_date": ev_date, "nearby_entities": []})
        resolved = await resolver.resolve_entities_batch(
            bank_id=bank_id,
            entities_data=entities_data,
            context=getattr(facts[0], "context", "") or "",
            unit_event_date=None,
            conn=conn,
            fq_table=fq_table,
        )
        for (uid, _name, ev_date), res in zip(dedup_inputs, resolved, strict=True):
            unit_entity_pairs.append((uid, str(res.entity_id), ev_date))

    if unit_entity_pairs:
        # Sort and deduplicate (unit_id, entity_id) pairs to avoid deadlocks and PK conflicts
        dedup_pairs_map: dict[tuple[str, str], datetime | None] = {}
        for uid, eid, ev_date in unit_entity_pairs:
            k = (uid, eid)
            if k not in dedup_pairs_map:
                dedup_pairs_map[k] = ev_date
        sorted_pairs = sorted((uid, eid, dt) for (uid, eid), dt in dedup_pairs_map.items())
        await ops.bulk_insert_unit_entities(
            conn,
            fq_table("unit_entities"),
            [p[0] for p in sorted_pairs],
            [p[1] for p in sorted_pairs],
        )
        # Update co-occurrences & flush mention stats inside the shard transaction
        await resolver.record_unit_entity_postings(
            sorted_pairs, bank_id=bank_id, store_write=False, fq_table=fq_table
        )

    await resolver.flush_pending_stats(conn=conn)

    if create_semantic_and_temporal_links:
        await sharded_links.create_temporal_links_batch_per_fact(
            conn, bank_id, inserted_ids, ops=ops, fq_table=fq_table
        )
        sem_thresh = float(getattr(get_config(), "semantic_link_min_similarity", 0.5))
        await sharded_links.create_semantic_links_batch(
            conn,
            bank_id,
            inserted_ids,
            [f.embedding for f in facts],
            threshold=sem_thresh,
            pre_computed_ann_links=ann_links,
            ops=ops,
            fq_table=fq_table,
        )

    causal_link_rows: list[tuple] = []
    for idx, (uid, fact) in enumerate(zip(inserted_ids, facts, strict=True)):
        for edge in getattr(fact, "causal_edges", None) or []:
            if edge.target_unit_id and edge.target_unit_id != uid:
                causal_link_rows.append((uid, str(edge.target_unit_id), edge.relation_type, 1.0, None))
        for rel in getattr(fact, "causal_relations", None) or []:
            t_idx = rel.target_fact_index
            if isinstance(t_idx, int) and 0 <= t_idx < len(inserted_ids) and t_idx != idx:
                causal_link_rows.append((uid, inserted_ids[t_idx], rel.relation_type, 1.0, None))

    if causal_link_rows:
        await sharded_links._bulk_insert_links(
            conn, causal_link_rows, bank_id=bank_id, ops=ops, fq_table=fq_table
        )

    after_entity_count = int(
        await conn.fetchval(f"SELECT COUNT(*) FROM {entities_table} WHERE bank_id = $1", bank_id) or 0
    )
    return inserted_ids, max(0, after_entity_count - before_entity_count)


class ShardedRetainSession(RetainSession):
    """Retain session committing documents, chunks, entities, facts, and links transactionally into shards."""

    def __init__(
        self,
        *,
        bank_id: str,
        config: Any,
        backend_provider: Callable[[], Awaitable[Any]],
        fq_table_provider: Callable[[Any, str], Awaitable[Callable[[str], str]]],
    ) -> None:
        self._bank_id = bank_id
        self._config = config
        self._backend_provider = backend_provider
        self._fq_table_provider = fq_table_provider
        self._docs: dict[str, _DocAccumulator] = {}
        self._doc_order: list[str] = []
        self._aborted = False

    async def add(self, part: RetainDocumentPart) -> None:
        doc = self._docs.get(part.document_id)
        if doc is None:
            doc = _DocAccumulator(document_id=part.document_id)
            self._docs[part.document_id] = doc
            self._doc_order.append(part.document_id)

        if part.document_body is not None:
            doc.document_body = part.document_body
        if part.content_hash:
            doc.content_hash = part.content_hash
        if part.tags or part.document_body is not None or part.replace_chunk_ids is not None:
            doc.tags = list(part.tags)
            doc.tags_explicit = True
        if part.metadata:
            doc.metadata.update(part.metadata)
        if part.chunk_texts:
            doc.has_chunk_payload = True
            for offset_idx, chunk_text in enumerate(part.chunk_texts):
                doc.chunks_by_index[part.chunk_offset + offset_idx] = chunk_text
        if part.facts:
            doc.facts.extend(part.facts)
        for uid, names in part.entity_names.items():
            doc.entity_names.setdefault(uid, []).extend(names)
        for uid, exact_names in part.exact_entity_names.items():
            doc.exact_entity_names.setdefault(uid, []).extend(exact_names)
        if part.replace_chunk_ids is not None and doc.replace_chunk_ids is None:
            doc.replace_chunk_ids = list(part.replace_chunk_ids)
        if part.expect_content_hash is not None and doc.expect_content_hash is None:
            doc.expect_content_hash = part.expect_content_hash

    async def abort(self) -> None:
        self._aborted = True
        self._docs.clear()
        self._doc_order.clear()

    async def commit(self) -> RetainResult:
        if self._aborted or not self._doc_order:
            return RetainResult()

        backend = await self._backend_provider()
        fq_table = await self._fq_table_provider(backend, self._bank_id)
        ops = ShardedPostgreSQLOps(fq_table)
        proxy = ShardedBackendProxy(backend, fq_table)
        store_doc_text = bool(getattr(self._config, "store_document_text", True))
        entity_lookup = str(getattr(get_config(), "retain_entity_lookup", "full") or "full")
        sem_thresh = float(getattr(get_config(), "semantic_link_min_similarity", 0.5))

        # Precompute ANN links outside the main write transaction using one shared connection.
        ann_by_doc: dict[str, list[tuple]] = {}
        docs_with_facts = [doc_id for doc_id in self._doc_order if self._docs[doc_id].facts]
        if docs_with_facts:
            async with acquire_with_retry(backend) as ann_conn:
                for doc_id in docs_with_facts:
                    doc = self._docs[doc_id]
                    unit_ids = [str(f.unit_id) for f in doc.facts]
                    embeddings = [f.embedding for f in doc.facts]
                    fact_types = [f.fact_type for f in doc.facts]
                    try:
                        ann_by_doc[doc_id] = await sharded_links.compute_semantic_links_ann(
                            ann_conn,
                            self._bank_id,
                            unit_ids,
                            embeddings,
                            fact_types=fact_types,
                            threshold=sem_thresh,
                            fq_table=fq_table,
                        )
                    except Exception as exc:
                        logger.warning(
                            "Failed to precompute sharded semantic ANN links for bank=%s document=%s: %s",
                            self._bank_id,
                            doc_id,
                            exc,
                            exc_info=True,
                        )
                        ann_by_doc[doc_id] = []

        unit_ids_out: dict[str, list[str]] = {}
        total_new_entities = 0

        async with acquire_with_retry(backend) as conn:
            async with conn.transaction():
                for doc_id in self._doc_order:
                    doc = self._docs[doc_id]
                    docs_table = fq_table("documents")

                    # Check content-hash precondition for concurrent append safety
                    existing_row = await conn.fetchrow(
                        f"SELECT content_hash, created_at FROM {docs_table} "
                        "WHERE id = $1 AND bank_id = $2 FOR UPDATE",
                        doc_id,
                        self._bank_id,
                    )
                    if doc.expect_content_hash is not None:
                        actual_hash = (existing_row["content_hash"] or "") if existing_row else ""
                        if actual_hash != doc.expect_content_hash:
                            raise StoreWriteConflict(
                                f"Concurrent update conflict on document {doc_id!r} in bank {self._bank_id!r}"
                            )

                    if doc.replace_chunk_ids is not None:
                        if not doc.replace_chunk_ids:
                            await delete_document_with_cleanup(
                                conn, ops, fq_table, self._bank_id, doc_id
                            )
                        else:
                            await _delete_units_for_chunks(
                                conn, ops, fq_table, self._bank_id, doc.replace_chunk_ids
                            )

                    retain_params, attachment_filenames, _ = parse_document_metadata(doc.metadata)
                    stored_retain_params = pack_stored_retain_params(retain_params, attachment_filenames)
                    stored_body = doc.document_body if store_doc_text else None
                    preserved_created = existing_row["created_at"] if existing_row else None

                    await conn.execute(
                        f"""
                        INSERT INTO {docs_table}
                            (id, bank_id, original_text, content_hash, retain_params, tags, created_at, updated_at)
                        VALUES ($1, $2, $3, $4, $5, $6, COALESCE($7, NOW()), NOW())
                        ON CONFLICT (id, bank_id) DO UPDATE
                        SET original_text = COALESCE(EXCLUDED.original_text, {docs_table}.original_text),
                            content_hash = CASE
                                WHEN EXCLUDED.content_hash = '' THEN {docs_table}.content_hash
                                ELSE EXCLUDED.content_hash
                            END,
                            retain_params = COALESCE(EXCLUDED.retain_params, {docs_table}.retain_params),
                            tags = CASE
                                WHEN $8 THEN EXCLUDED.tags
                                ELSE {docs_table}.tags
                            END,
                            updated_at = NOW()
                        """,
                        doc_id,
                        self._bank_id,
                        stored_body,
                        doc.content_hash,
                        stored_retain_params,
                        doc.tags,
                        preserved_created,
                        doc.tags_explicit,
                    )

                    if doc.has_chunk_payload and doc.chunks_by_index:
                        import hashlib

                        sorted_indices = sorted(doc.chunks_by_index)
                        c_ids = [build_chunk_id(self._bank_id, doc_id, idx) for idx in sorted_indices]
                        c_texts = [doc.chunks_by_index[idx] if store_doc_text else "" for idx in sorted_indices]
                        c_hashes = [
                            hashlib.sha256(doc.chunks_by_index[idx].encode("utf-8")).hexdigest()
                            for idx in sorted_indices
                        ]
                        chunks_table = fq_table("chunks")
                        if doc.replace_chunk_ids == [] or (doc.replace_chunk_ids is None and doc.document_body is not None and sorted_indices[0] == 0):
                            # Clean orphaned tail chunks via _delete_units_for_chunks so observation/graph/entity cleanup runs.
                            stale_rows = await conn.fetch(
                                f"SELECT chunk_id FROM {chunks_table} "
                                "WHERE bank_id = $1 AND document_id = $2 AND NOT (chunk_id = ANY($3::text[]))",
                                self._bank_id,
                                doc_id,
                                c_ids,
                            )
                            if stale_rows:
                                await _delete_units_for_chunks(
                                    conn,
                                    ops,
                                    fq_table,
                                    self._bank_id,
                                    [r["chunk_id"] for r in stale_rows],
                                    delete_chunks=True,
                                )
                        await conn.execute(
                            f"""
                            INSERT INTO {chunks_table} (chunk_id, document_id, bank_id, chunk_index, chunk_text, content_hash)
                            SELECT u.chunk_id, $2, $1, u.chunk_index, u.chunk_text, u.content_hash
                            FROM unnest($3::text[], $4::int[], $5::text[], $6::text[])
                                AS u(chunk_id, chunk_index, chunk_text, content_hash)
                            ON CONFLICT (chunk_id) DO UPDATE
                            SET chunk_text = EXCLUDED.chunk_text,
                                content_hash = EXCLUDED.content_hash
                            """,
                            self._bank_id,
                            doc_id,
                            c_ids,
                            sorted_indices,
                            c_texts,
                            c_hashes,
                        )

                    if doc.facts:
                        written_ids, minted = await persist_sharded_facts(
                            conn=conn,
                            proxy=proxy,
                            fq_table=fq_table,
                            bank_id=self._bank_id,
                            facts=doc.facts,
                            document_id=doc_id,
                            unit_entity_names=doc.entity_names,
                            unit_exact_entity_names=doc.exact_entity_names,
                            entity_lookup=entity_lookup,
                            ann_links=ann_by_doc.get(doc_id),
                        )
                        unit_ids_out[doc_id] = written_ids
                        total_new_entities += minted

        return RetainResult(unit_ids=unit_ids_out, new_entities=total_new_entities)
