"""Tamper-evident audit store for mutex snapshots and breaker trip vouchers."""

from .contracts import (
    ERR_AUDIT_CHAIN_BROKEN,
    ERR_AUDIT_NOT_FOUND,
    AuditChainVerification,
    AuditSlotSnapshotRecord,
    AuditStoreError,
    AuditTripVoucherRecord,
)
from .service import EbookAbAuditService

__all__ = [
    "AuditChainVerification",
    "AuditSlotSnapshotRecord",
    "AuditStoreError",
    "AuditTripVoucherRecord",
    "ERR_AUDIT_CHAIN_BROKEN",
    "ERR_AUDIT_NOT_FOUND",
    "EbookAbAuditService",
]
