"""Convenience import path for the late-backfill (补报) subsystem.

The canonical implementation lives in :mod:`ebook_ab_breaker.backfill_readback`.
This module re-exports its public API so callers can use either
``ebook_ab_breaker.backfill`` or ``ebook_ab_breaker.readback``.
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
