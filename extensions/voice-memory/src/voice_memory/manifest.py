"""ExtensionPackageManifest definition for voice-memory."""

from __future__ import annotations

from hindsight_ext_composite.manifest import ExtensionPackageManifest

from voice_memory.migrations import MIGRATION_SCHEMA, MIGRATIONS_VERSIONS_DIR

MANIFEST = ExtensionPackageManifest(
    id="voice_memory",
    extensions={
        "http": "voice_memory.http_extension:VoiceMemoryHttpExtension",
    },
    file_parsers=("voice_memory.parser:create_qianfan_parser",),
    migration_schema=MIGRATION_SCHEMA,
    migration_versions="voice_memory.manifest:MIGRATIONS_VERSIONS_DIR",
    has_ui=False,
    description="Voice recording ingestion via Qianfan topspeed ASR with usage ledger and observability.",
)

__all__ = ["MANIFEST", "MIGRATIONS_VERSIONS_DIR", "MIGRATION_SCHEMA"]
