"""Manifest specification and entry-point discovery for oh-my-hindsight extension packages."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from importlib.metadata import EntryPoint, entry_points
from types import MappingProxyType
from typing import Iterable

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


def _validate_class_path(path: str, *, pkg_id: str, kind: str) -> str:
    if not isinstance(path, str):
        raise ManifestError(f"Package {pkg_id!r} extension {kind!r} path must be a string, got {type(path).__name__}")
    stripped = path.strip()
    if ":" not in stripped:
        raise ManifestError(
            f"Package {pkg_id!r} extension {kind!r} has invalid path {path!r}; expected 'module.path:ClassName'"
        )
    mod, cls = stripped.rsplit(":", 1)
    if not mod or not cls:
        raise ManifestError(
            f"Package {pkg_id!r} extension {kind!r} has invalid path {path!r}; expected 'module.path:ClassName'"
        )
    return stripped


def _normalize_str_tuple(values: Iterable[str], *, pkg_id: str, field_name: str) -> tuple[str, ...]:
    result: list[str] = []
    for item in values:
        if not isinstance(item, str) or not item.strip():
            raise ManifestError(f"Package {pkg_id!r} {field_name} entries must be non-empty strings, got {item!r}")
        result.append(item.strip())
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
            normalized_extensions[kind] = _validate_class_path(raw_target, pkg_id=pkg_id, kind=kind)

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


def _load_manifest_from_entry_point(ep: EntryPoint) -> ExtensionPackageManifest:
    loaded = ep.load()
    if callable(loaded) and not isinstance(loaded, ExtensionPackageManifest):
        loaded = loaded()
    if not isinstance(loaded, ExtensionPackageManifest):
        raise ManifestError(
            f"Entry point {ep.name!r} ({ep.value}) did not resolve to an ExtensionPackageManifest"
        )
    return loaded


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
