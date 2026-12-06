"""Late-sample backfill and read-back ramp recovery package (补报回读放量).

Public entry points:

* :class:`BackfillReadbackService` -- durable idempotent ingestion,
  borrow-time version attribution, per-experiment cohort evaluation, cooldown
  credit, risk-gated restore decision, and lock-serialized routing publication.
* :class:`BackfillSubmission` / :class:`BackfillReport` / :class:`PendingBorrow`
  -- typed input contracts.
* :class:`ReadbackPolicy` -- ramp decision thresholds.
* :func:`parse_backfill_submission` -- flexible JSON parsing for CLI/HTTP.
"""

from .contracts import (
    ACTION_ALREADY_OPEN,
    ACTION_DEFER_PENDING,
    ACTION_HOLD_COOLDOWN,
    ACTION_KEEP_BACKFILL_RISK,
    ACTION_RESTORE_SPLIT,
    ERR_BACKFILL_INVALID,
    ERR_READBACK_STATE,
    REASON_ALREADY_RESTORED,
    REASON_BACKFILL_BREACH,
    REASON_COOLDOWN_REMAINING,
    REASON_PENDING_SLOW_READS,
    REASON_READBACK_CLEAN,
    BackfillIngestResult,
    BackfillReadbackError,
    BackfillReport,
    BackfillSubmission,
    PendingBorrow,
    ReadbackPolicy,
    ReadbackProcessResult,
    ReadbackRampDecision,
    RoutingConclusion,
)
from .ledger import BackfillReadbackLedger
from .parsing import parse_backfill_submission, report_from_dict
from .readback import decide_readback_plan, evaluation_digest, classify_cohort_risk, choose_risk_cohort
from .service import BackfillReadbackService, readback_result_to_dict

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
    "ERR_BACKFILL_INVALID",
    "ERR_READBACK_STATE",
    "PendingBorrow",
    "REASON_ALREADY_RESTORED",
    "REASON_BACKFILL_BREACH",
    "REASON_COOLDOWN_REMAINING",
    "REASON_PENDING_SLOW_READS",
    "REASON_READBACK_CLEAN",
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
