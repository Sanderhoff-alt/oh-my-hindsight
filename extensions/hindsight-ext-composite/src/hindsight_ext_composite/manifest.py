"""Manifest specification and entry-point discovery for oh-my-hindsight extension packages."""

from __future__ import annotations

import heapq
import importlib
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from importlib.metadata import EntryPoint, entry_points
from types import MappingProxyType

ENTRY_POINT_GROUP = "oh_my_hindsight.extensions"

_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")

# Maps lowercase manifest extension key -> (HINDSIGHT_API_<PREFIX>_EXTENSION prefix, composite class path or None).
# None means the extension point is mutually exclusive and never composed.
EXTENSION_KIND_SPECS: Mapping[str, tuple[str, str | None]] = MappingProxyType(
    {
        "tenant": ("TENANT", None),
        "memories": ("MEMORIES", None),
        "operation_validator": (
            "OPERATION_VALIDATOR",
            "hindsight_ext_composite:CompositeOperationValidator",
        ),
        "memory_defense": (
            "MEMORY_DEFENSE",
            "hindsight_ext_composite:CompositeMemoryDefense",
        ),
        "llm_request": (
            "LLM_REQUEST",
            "hindsight_ext_composite:CompositeLLMRequestExtension",
        ),
        "model_call": (
            "MODEL_CALL",
            "hindsight_ext_composite:CompositeModelCallExtension",
        ),
        "http": (
            "HTTP",
            "hindsight_ext_composite:CompositeHttpExtension",
        ),
        "mcp": (
            "MCP",
            "hindsight_ext_composite:CompositeMCPExtension",
        ),
    }
)

EXCLUSIVE_KINDS: frozenset[str] = frozenset(
    kind for kind, (_, composite) in EXTENSION_KIND_SPECS.items() if composite is None
)


class ManifestError(ValueError):
    """Raised when an ExtensionPackageManifest or entry point is invalid."""


def _validate_object_ref(path: str, *, label: str) -> str:
    if not isinstance(path, str):
        raise ManifestError(f"{label} must be a string, got {type(path).__name__}")
    stripped = path.strip()
    if ":" not in stripped:
        raise ManifestError(
            f"{label} has invalid path {path!r}; expected 'module.path:attr'"
        )
    mod, attr = stripped.rsplit(":", 1)
    if not mod or not attr:
        raise ManifestError(
            f"{label} has invalid path {path!r}; expected 'module.path:attr'"
        )
    return stripped


def resolve_object_ref(ref: str) -> object:
    """Import and return the object referenced by ``module.path:attr``."""
    cleaned = _validate_object_ref(ref, label=f"Object reference {ref!r}")
    module_name, attr_path = cleaned.rsplit(":", 1)
    obj: object = importlib.import_module(module_name)
    for part in attr_path.split("."):
        obj = getattr(obj, part)
    return obj


def _normalize_str_tuple(values: Iterable[str], *, pkg_id: str, field_name: str) -> tuple[str, ...]:
    result: list[str] = []
    for item in values:
        if not isinstance(item, str) or not item.strip():
            raise ManifestError(f"Package {pkg_id!r} {field_name} entries must be non-empty strings, got {item!r}")
        result.append(item.strip())
    return tuple(dict.fromkeys(result))


def _normalize_ref_tuple(values: Iterable[str], *, pkg_id: str, field_name: str) -> tuple[str, ...]:
    if isinstance(values, (str, bytes)):
        raise ManifestError(f"Package {pkg_id!r} {field_name} must be a sequence of object refs, got {type(values).__name__}")
    result: list[str] = []
    for item in values:
        cleaned = _validate_object_ref(item, label=f"Package {pkg_id!r} {field_name}")
        result.append(cleaned)
    return tuple(dict.fromkeys(result))


@dataclass(frozen=True)
class ExtensionPackageManifest:
    """Declarative metadata registered via entry_points('oh_my_hindsight.extensions')."""

    id: str
    extensions: Mapping[str, str] = field(default_factory=dict)
    has_ui: bool = False
    requires: tuple[str, ...] = ()
    required_envs: tuple[str, ...] = ()
    description: str = ""
    file_parsers: tuple[str, ...] = ()
    migration_versions: str | None = None
    migration_script_location: str | None = None
    migration_schema: str | None = None
    migration_hook: str | None = None

    @property
    def has_migrations(self) -> bool:
        """Whether this package declares self-managed PostgreSQL migrations."""
        return bool(
            self.migration_versions or self.migration_script_location or self.migration_hook
        )

    def __post_init__(self) -> None:
        if not isinstance(self.id, str) or not _ID_RE.fullmatch(self.id.strip()):
            raise ManifestError(
                f"Invalid package id {self.id!r}; expected alphanumeric characters, '-' or '_'"
            )
        pkg_id = self.id.strip()
        object.__setattr__(self, "id", pkg_id)

        if not isinstance(self.extensions, Mapping):
            raise ManifestError(f"Package {pkg_id!r} extensions must be a mapping")

        normalized_extensions: dict[str, str] = {}
        for raw_kind, raw_target in self.extensions.items():
            if not isinstance(raw_kind, str):
                raise ManifestError(f"Package {pkg_id!r} extension key must be a string, got {raw_kind!r}")
            kind = raw_kind.strip().lower()
            if kind not in EXTENSION_KIND_SPECS:
                raise ManifestError(
                    f"Package {pkg_id!r} declares unknown extension point {raw_kind!r}; "
                    f"supported: {sorted(EXTENSION_KIND_SPECS)}"
                )
            if kind in normalized_extensions:
                raise ManifestError(f"Package {pkg_id!r} declares duplicate extension point {kind!r}")
            normalized_extensions[kind] = _validate_object_ref(
                raw_target,
                label=f"Package {pkg_id!r} extension {kind!r}",
            )

        object.__setattr__(self, "extensions", MappingProxyType(normalized_extensions))
        object.__setattr__(self, "has_ui", bool(self.has_ui))
        object.__setattr__(
            self,
            "requires",
            _normalize_str_tuple(self.requires, pkg_id=pkg_id, field_name="requires"),
        )
        object.__setattr__(
            self,
            "required_envs",
            _normalize_str_tuple(self.required_envs, pkg_id=pkg_id, field_name="required_envs"),
        )
        object.__setattr__(
            self,
            "file_parsers",
            _normalize_ref_tuple(self.file_parsers, pkg_id=pkg_id, field_name="file_parsers"),
        )

        for field_name in ("migration_versions", "migration_script_location", "migration_hook"):
            raw_ref = getattr(self, field_name)
            if raw_ref is None:
                continue
            if not str(raw_ref).strip():
                object.__setattr__(self, field_name, None)
                continue
            object.__setattr__(
                self,
                field_name,
                _validate_object_ref(raw_ref, label=f"Package {pkg_id!r} {field_name}"),
            )

        if self.migration_schema is not None:
            if not isinstance(self.migration_schema, str):
                raise ManifestError(f"Package {pkg_id!r} migration_schema must be a string or None")
            cleaned_schema = self.migration_schema.strip()
            object.__setattr__(self, "migration_schema", cleaned_schema or None)

        if self.migration_hook and (self.migration_versions or self.migration_script_location):
            raise ManifestError(
                f"Package {pkg_id!r} cannot combine migration_hook with "
                "migration_versions/migration_script_location"
            )


def _load_manifest_from_entry_point(ep: EntryPoint) -> ExtensionPackageManifest:
    loaded = ep.load()
    if callable(loaded) and not isinstance(loaded, ExtensionPackageManifest):
        loaded = loaded()
    if not isinstance(loaded, ExtensionPackageManifest):
        raise ManifestError(
            f"Entry point {ep.name!r} ({ep.value}) did not resolve to an ExtensionPackageManifest"
        )
    return loaded


def parse_enabled_extensions(raw: str | None) -> list[str]:
    """Parse comma-separated package IDs, stripping whitespace and preserving order."""
    if not raw or not raw.strip():
        return []
    seen: list[str] = []
    for part in raw.split(","):
        pkg_id = part.strip()
        if pkg_id and pkg_id not in seen:
            seen.append(pkg_id)
    return seen


def toposort_manifests(
    enabled_ids: list[str],
    manifests: Mapping[str, ExtensionPackageManifest],
) -> list[ExtensionPackageManifest]:
    """Topologically order active manifests by `requires`, preserving declared order on ties."""
    order = {pkg_id: idx for idx, pkg_id in enumerate(enabled_ids)}
    enabled_set = set(enabled_ids)

    indegree: dict[str, int] = {pkg_id: 0 for pkg_id in enabled_ids}
    dependents: dict[str, list[str]] = {pkg_id: [] for pkg_id in enabled_ids}
    for pkg_id in enabled_ids:
        for dep in manifests[pkg_id].requires:
            if dep in enabled_set:
                indegree[pkg_id] += 1
                dependents[dep].append(pkg_id)

    heap: list[tuple[int, str]] = [(order[pkg_id], pkg_id) for pkg_id, deg in indegree.items() if deg == 0]
    heapq.heapify(heap)

    ordered: list[ExtensionPackageManifest] = []
    while heap:
        _, current = heapq.heappop(heap)
        ordered.append(manifests[current])
        for child_id in dependents[current]:
            indegree[child_id] -= 1
            if indegree[child_id] == 0:
                heapq.heappush(heap, (order[child_id], child_id))

    if len(ordered) != len(enabled_ids):
        remaining = [pkg_id for pkg_id in enabled_ids if indegree[pkg_id] > 0]
        raise ManifestError(f"Cyclic package dependency detected among: {', '.join(remaining)}")

    return ordered


def discover_manifests(group: str = ENTRY_POINT_GROUP) -> dict[str, ExtensionPackageManifest]:
    """Discover all registered ExtensionPackageManifest entries in deterministic order."""
    discovered: dict[str, ExtensionPackageManifest] = {}
    for ep in sorted(entry_points(group=group), key=lambda item: (item.name, item.value)):
        manifest = _load_manifest_from_entry_point(ep)
        if manifest.id in discovered:
            raise ManifestError(
                f"Duplicate extension package manifest id {manifest.id!r} (entry point {ep.name!r})"
            )
        discovered[manifest.id] = manifest
    return discovered
