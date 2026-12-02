"""Composable backend wrappers, manifest bootstrapper, and PG migration helpers."""

from hindsight_ext_composite.bootstrap import BootstrapError, main, prepare_environment, resolve_bootstrap_env
from hindsight_ext_composite.composites import (
    CompositeHttpExtension,
    CompositeLLMRequestExtension,
    CompositeMCPExtension,
    CompositeMemoryDefense,
    CompositeModelCallExtension,
    CompositeOperationValidator,
)
from hindsight_ext_composite.lifecycle import BRIDGE_HTTP_CLASS, OmhLifecycleBridgeHttpExtension
from hindsight_ext_composite.manifest import (
    ENTRY_POINT_GROUP,
    EXCLUSIVE_KINDS,
    EXTENSION_KIND_SPECS,
    ExtensionPackageManifest,
    ManifestError,
    discover_manifests,
)
from hindsight_ext_composite.migrations import (
    OMH_ADVISORY_LOCK_CLASSID,
    compute_advisory_lock_objid,
    resolve_extension_database_url,
    run_extension_migrations,
    run_extension_migrations_sync,
)

from hindsight_ext_composite.worker import main as worker_main, run_with_worker_hooks

__all__ = [
    "BRIDGE_HTTP_CLASS",
    "BootstrapError",
    "CompositeHttpExtension",
    "CompositeLLMRequestExtension",
    "CompositeMCPExtension",
    "CompositeMemoryDefense",
    "CompositeModelCallExtension",
    "CompositeOperationValidator",
    "ENTRY_POINT_GROUP",
    "EXCLUSIVE_KINDS",
    "EXTENSION_KIND_SPECS",
    "ExtensionPackageManifest",
    "ManifestError",
    "OMH_ADVISORY_LOCK_CLASSID",
    "OmhLifecycleBridgeHttpExtension",
    "compute_advisory_lock_objid",
    "discover_manifests",
    "main",
    "prepare_environment",
    "resolve_bootstrap_env",
    "resolve_extension_database_url",
    "run_extension_migrations",
    "run_extension_migrations_sync",
    "run_with_worker_hooks",
    "worker_main",
]
