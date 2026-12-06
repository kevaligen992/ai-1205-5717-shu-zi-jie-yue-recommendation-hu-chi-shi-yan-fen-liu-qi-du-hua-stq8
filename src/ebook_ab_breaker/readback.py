"""Top-level read-back / late-backfill facade re-export.

The full implementation lives in the :mod:`ebook_ab_breaker.backfill_readback`
subpackage (consistent with the other domain subpackages).  This module is a
convenience import path for callers that think of the capability as the
"read-back ramp" loop:

    from ebook_ab_breaker.readback import BackfillReadbackService, ReadbackPolicy
"""

from __future__ import annotations

from ebook_ab_breaker.backfill_readback import (
    ACTION_ALREADY_OPEN,
    ACTION_DEFER_PENDING,
    ACTION_HOLD_COOLDOWN,
    ACTION_KEEP_BACKFILL_RISK,
    ACTION_RESTORE_SPLIT,
    BackfillIngestResult,
    BackfillReadbackError,
    BackfillReadbackLedger,
    BackfillReadbackService,
    BackfillReport,
    BackfillSubmission,
    PendingBorrow,
    ReadbackPolicy,
    ReadbackProcessResult,
    ReadbackRampDecision,
    RoutingConclusion,
    choose_risk_cohort,
    classify_cohort_risk,
    decide_readback_plan,
    evaluation_digest,
    parse_backfill_submission,
    readback_result_to_dict,
    report_from_dict,
)

__all__ = [
    "ACTION_ALREADY_OPEN",
    "ACTION_DEFER_PENDING",
    "ACTION_HOLD_COOLDOWN",
    "ACTION_KEEP_BACKFILL_RISK",
    "ACTION_RESTORE_SPLIT",
    "BackfillIngestResult",
    "BackfillReadbackError",
    "BackfillReadbackLedger",
    "BackfillReadbackService",
    "BackfillReport",
    "BackfillSubmission",
    "PendingBorrow",
    "ReadbackPolicy",
    "ReadbackProcessResult",
    "ReadbackRampDecision",
    "RoutingConclusion",
    "choose_risk_cohort",
    "classify_cohort_risk",
    "decide_readback_plan",
    "evaluation_digest",
    "parse_backfill_submission",
    "readback_result_to_dict",
    "report_from_dict",
]
