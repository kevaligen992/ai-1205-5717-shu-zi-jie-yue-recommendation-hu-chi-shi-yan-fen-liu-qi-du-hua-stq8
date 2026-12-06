"""Salted 64-bit FNV-1a reader bucketing package."""

from .contracts import (
    ERR_EMPTY_READER_ID,
    ERR_INVALID_TOTAL_SLOTS,
    ERR_STALE_ASSIGNER_CACHE,
    REASON_BREAKER_TRIPPED_TO_CONTROL,
    REASON_MUTEX_SLOT_MATCH,
    REASON_RULE_OVERRIDE,
    REASON_UNALLOCATED_SLOT,
    DispersionReport,
    ReaderAssignerError,
    ReaderAssignmentDecision,
    ReaderAssignmentRequest,
)
from .service import ReaderFnvAssignerService

__all__ = [
    "DispersionReport",
    "ERR_EMPTY_READER_ID",
    "ERR_INVALID_TOTAL_SLOTS",
    "ERR_STALE_ASSIGNER_CACHE",
    "REASON_BREAKER_TRIPPED_TO_CONTROL",
    "REASON_MUTEX_SLOT_MATCH",
    "REASON_RULE_OVERRIDE",
    "REASON_UNALLOCATED_SLOT",
    "ReaderAssignerError",
    "ReaderAssignmentDecision",
    "ReaderAssignmentRequest",
    "ReaderFnvAssignerService",
]
