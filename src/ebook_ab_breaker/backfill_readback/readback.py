"""Pure decision logic turning versioned backfill evaluations into ramp actions.

The decision is deliberately deterministic and side-effect free so it can be
unit-tested independently of SQLite, locks, and HTTP.  The service facade owns
persistence, locking, snapshot publication, and cache propagation.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

from ebook_ab_breaker.core.ebook_wal import canonical_config_hash
from ebook_ab_breaker.dropoff_trip_switch.contracts import (
    STATE_CLOSED,
    STATE_TRIPPED_CONTROL,
    TRIP_REASON_ALL_TREATMENT_DROPOUT,
    TRIP_REASON_CONSECUTIVE_DROPOUT_BREACH,
    TRIP_REASON_SEVERE_DROPOUT_LIFT,
    BreakerPolicy,
    BreakerWindowState,
)
from ebook_ab_breaker.dropout_burn_monitor.contracts import (
    BUCKET_ALL_DROPOUT,
    ExperimentDropoutReport,
)

from .contracts import (
    ACTION_ALREADY_OPEN,
    ACTION_DEFER_PENDING,
    ACTION_HOLD_COOLDOWN,
    ACTION_KEEP_BACKFILL_RISK,
    ACTION_RESTORE_SPLIT,
    REASON_ALREADY_RESTORED,
    REASON_BACKFILL_BREACH,
    REASON_COOLDOWN_REMAINING,
    REASON_PENDING_SLOW_READS,
    REASON_READBACK_CLEAN,
    ReadbackPolicy,
)


def evaluation_digest(cohort_reports: Sequence[ExperimentDropoutReport], report_keys: Sequence[str]) -> str:
    """Bind a decision to the exact evaluated cohorts and accepted report keys."""
    payload = {
        "cohorts": [
            {
                "catalog_version": r.catalog_version,
                "config_hash": r.config_hash,
                "breach_detected": r.breach_detected,
                "cuped_lift": round(r.cuped_lift, 12),
                "z_score": round(r.z_score, 12),
                "p_value": round(r.p_value_one_sided, 12),
                "treatment_borrows": r.treatment_metrics.borrow_count,
                "treatment_dropouts": r.treatment_metrics.dropout_count,
                "control_borrows": r.control_metrics.borrow_count,
                "control_dropouts": r.control_metrics.dropout_count,
                "treatment_status": r.treatment_metrics.bucket_status,
            }
            for r in cohort_reports
        ],
        "report_keys": sorted(report_keys),
    }
    return canonical_config_hash(payload)


def classify_cohort_risk(
    report: ExperimentDropoutReport,
    breaker_policy: BreakerPolicy | None = None,
) -> str | None:
    """Return the breaker trip reason implied by a backfill cohort, or None."""
    policy = breaker_policy or BreakerPolicy()
    treat = report.treatment_metrics
    ctrl = report.control_metrics

    all_treat_dropout = (
        treat.bucket_status == BUCKET_ALL_DROPOUT
        and treat.borrow_count >= policy.min_borrow_for_all_dropout_trip
        and ctrl.bucket_status != BUCKET_ALL_DROPOUT
        and report.raw_lift > 0.0
    )
    if all_treat_dropout:
        return TRIP_REASON_ALL_TREATMENT_DROPOUT
    if report.breach_detected and report.cuped_lift >= policy.severe_lift_immediate_trip:
        return TRIP_REASON_SEVERE_DROPOUT_LIFT
    if report.breach_detected:
        return TRIP_REASON_CONSECUTIVE_DROPOUT_BREACH
    return None


def choose_risk_cohort(
    cohorts: Sequence[tuple[int | None, ExperimentDropoutReport]],
    breaker_policy: BreakerPolicy | None = None,
) -> tuple[int | None, ExperimentDropoutReport, str] | None:
    """Select the risk-dominant cohort (any breach blocks restoration).

    Priority follows the breaker's immediate-trip ordering; among comparable
    cohorts the largest CUPED lift / z-score wins so the emitted conclusion
    corresponds to the strongest evidence.
    """
    risks: list[tuple[int, float, float, tuple[int | None, ExperimentDropoutReport, str]]] = []
    for version, report in cohorts:
        reason = classify_cohort_risk(report, breaker_policy)
        if reason is None:
            continue
        priority = {
            TRIP_REASON_ALL_TREATMENT_DROPOUT: 3,
            TRIP_REASON_SEVERE_DROPOUT_LIFT: 2,
            TRIP_REASON_CONSECUTIVE_DROPOUT_BREACH: 1,
        }.get(reason, 0)
        risks.append((priority, report.cuped_lift, report.z_score, (version, report, reason)))
    if not risks:
        return None
    risks.sort(key=lambda item: (item[0], item[1], item[2]), reverse=True)
    return risks[0][3]


@dataclass(frozen=True)
class ReadbackPlan:
    """Pure decision output before any side effect."""

    action: str
    reason_code: str
    backfill_breach: bool
    risk_trip_reason: str | None
    effective_routing_tripped: bool
    diagnostics: tuple[str, ...] = ()


def decide_readback_plan(
    *,
    cohorts: Sequence[tuple[int | None, ExperimentDropoutReport]],
    breaker_state: BreakerWindowState,
    pending_remaining: int,
    current_snapshot_tripped: bool,
    policy: ReadbackPolicy = ReadbackPolicy(),
    breaker_policy: BreakerPolicy | None = None,
) -> ReadbackPlan:
    """Apply the read-back decision policy to evaluated cohorts and runtime state.

    Decision precedence (safety first):

    1. Any version cohort reveals guardrail risk  -> keep/return to control.
    2. Breaker cooldown windows still remaining  -> hold (routing stays control).
    3. Slow-read borrows still unreported beyond tolerance -> defer restore.
    4. Breaker CLOSED and snapshot already split -> no-op success.
    5. Otherwise                                  -> restore the A/B split (放量).
    """
    risk = choose_risk_cohort(cohorts, breaker_policy)
    diagnostics: list[str] = []
    versions = tuple(sorted({v for v, _ in cohorts if v is not None}))
    if versions:
        diagnostics.append(f"BACKFILL_VERSIONS_ATTRIBUTED:{','.join(str(v) for v in versions)}")
    if pending_remaining > 0:
        diagnostics.append(f"SLOW_READ_PENDING_REMAINING:{pending_remaining}")

    if policy.block_restore_on_backfill_breach and risk is not None:
        _, _, reason = risk
        return ReadbackPlan(
            action=ACTION_KEEP_BACKFILL_RISK,
            reason_code=REASON_BACKFILL_BREACH,
            backfill_breach=True,
            risk_trip_reason=reason,
            effective_routing_tripped=True,
            diagnostics=tuple(diagnostics),
        )

    if breaker_state.state == STATE_TRIPPED_CONTROL and breaker_state.cooldown_remaining > 0:
        diagnostics.append(f"COOLDOWN_REMAINING:{breaker_state.cooldown_remaining}")
        return ReadbackPlan(
            action=ACTION_HOLD_COOLDOWN,
            reason_code=REASON_COOLDOWN_REMAINING,
            backfill_breach=False,
            risk_trip_reason=None,
            effective_routing_tripped=True,
            diagnostics=tuple(diagnostics),
        )

    if pending_remaining > policy.max_pending_unreported:
        return ReadbackPlan(
            action=ACTION_DEFER_PENDING,
            reason_code=REASON_PENDING_SLOW_READS,
            backfill_breach=False,
            risk_trip_reason=None,
            effective_routing_tripped=True,
            diagnostics=tuple(diagnostics),
        )

    if breaker_state.state == STATE_CLOSED and not current_snapshot_tripped:
        return ReadbackPlan(
            action=ACTION_ALREADY_OPEN,
            reason_code=REASON_ALREADY_RESTORED,
            backfill_breach=False,
            risk_trip_reason=None,
            effective_routing_tripped=False,
            diagnostics=tuple(diagnostics),
        )

    return ReadbackPlan(
        action=ACTION_RESTORE_SPLIT,
        reason_code=REASON_READBACK_CLEAN,
        backfill_breach=False,
        risk_trip_reason=None,
        effective_routing_tripped=False,
        diagnostics=tuple(diagnostics),
    )
