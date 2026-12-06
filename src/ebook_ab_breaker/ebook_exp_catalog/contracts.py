"""Data contracts and error codes for the versioned experiment catalog."""

from __future__ import annotations

from dataclasses import dataclass

ERR_STALE_CATALOG_VERSION = "ERR_STALE_CATALOG_VERSION"
ERR_CATALOG_LAYER_MISSING = "ERR_CATALOG_LAYER_MISSING"
ERR_INVALIDATION_DAG_CYCLE = "ERR_INVALIDATION_DAG_CYCLE"


class CatalogError(ValueError):
    """Domain error raised on optimistic version conflict or corrupt catalog state."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class CatalogVersionRecord:
    """Immutable metadata row representing one committed catalog snapshot."""

    layer_id: str
    catalog_version: int
    config_hash: str
    reason: str
    tripped_experiments: tuple[str, ...]
    committed_at_utc: str


@dataclass(frozen=True)
class CatalogInvalidationEvent:
    """Propagated invalidation signal emitted on catalog or breaker state transitions."""

    layer_id: str
    previous_version: int
    previous_config_hash: str
    new_version: int
    new_config_hash: str
    affected_modules: tuple[str, ...]
    reason: str
    emitted_at_utc: str
