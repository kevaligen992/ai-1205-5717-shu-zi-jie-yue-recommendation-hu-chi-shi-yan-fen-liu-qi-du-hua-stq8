"""Versioned experiment catalog and WAL snapshot persistence package."""

from .contracts import (
    ERR_CATALOG_LAYER_MISSING,
    ERR_INVALIDATION_DAG_CYCLE,
    ERR_STALE_CATALOG_VERSION,
    CatalogError,
    CatalogInvalidationEvent,
    CatalogVersionRecord,
)
from .service import DEFAULT_INVALIDATION_DAG, EbookExpCatalogService

__all__ = [
    "CatalogError",
    "CatalogInvalidationEvent",
    "CatalogVersionRecord",
    "DEFAULT_INVALIDATION_DAG",
    "ERR_CATALOG_LAYER_MISSING",
    "ERR_INVALIDATION_DAG_CYCLE",
    "ERR_STALE_CATALOG_VERSION",
    "EbookExpCatalogService",
]
