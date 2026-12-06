"""Chapter-1 dropout guardrail monitoring and leakage-free CUPED package."""

from .contracts import (
    BUCKET_ALL_DROPOUT,
    BUCKET_ALL_RETAINED,
    BUCKET_EMPTY_EXPOSURE,
    BUCKET_OK,
    BUCKET_ZERO_BORROW,
    DIAG_CUPED_ACTIVE,
    DIAG_CUPED_INSUFFICIENT_BASELINE,
    DIAG_CUPED_ZERO_PRE_VARIANCE,
    DIAG_LEAKAGE_FILTERED_POST_EVENTS,
    ERR_STALE_MONITOR_CACHE,
    BorrowOutcomeRecord,
    CupedBaselineStats,
    DropoutMonitorError,
    ExperimentDropoutReport,
    ReaderHistoryEvent,
    VariantDropoutMetrics,
)
from .service import DropoutBurnMonitorService

__all__ = [
    "BUCKET_ALL_DROPOUT",
    "BUCKET_ALL_RETAINED",
    "BUCKET_EMPTY_EXPOSURE",
    "BUCKET_OK",
    "BUCKET_ZERO_BORROW",
    "BorrowOutcomeRecord",
    "CupedBaselineStats",
    "DIAG_CUPED_ACTIVE",
    "DIAG_CUPED_INSUFFICIENT_BASELINE",
    "DIAG_CUPED_ZERO_PRE_VARIANCE",
    "DIAG_LEAKAGE_FILTERED_POST_EVENTS",
    "DropoutBurnMonitorService",
    "DropoutMonitorError",
    "ERR_STALE_MONITOR_CACHE",
    "ExperimentDropoutReport",
    "ReaderHistoryEvent",
    "VariantDropoutMetrics",
]
