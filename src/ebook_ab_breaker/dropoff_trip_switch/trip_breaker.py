"""Circuit breaker state transitions, hysteresis, and trip voucher construction."""

from __future__ import annotations

from dataclasses import replace

from ebook_ab_breaker.borrow_srm_detector.contracts import SrmCheckResult
from ebook_ab_breaker.core.ebook_wal import canonical_config_hash, utc_now_iso
from ebook_ab_breaker.dropout_burn_monitor.contracts import (
    BUCKET_ALL_DROPOUT,
    ExperimentDropoutReport,
)

from .contracts import (
    ERR_BREAKER_INVALID_STATE,
    STATE_CLOSED,
    STATE_TRIPPED_CONTROL,
    STATE_WARNING,
    TRIP_REASON_ALL_TREATMENT_DROPOUT,
    TRIP_REASON_CONSECUTIVE_DROPOUT_BREACH,
    TRIP_REASON_NONE,
    TRIP_REASON_SEVERE_DROPOUT_LIFT,
    TRIP_REASON_SRM_ALLOCATION_SKEW,
    BreakerPolicy,
    BreakerWindowState,
    TripEvaluationResult,
    TripSwitchError,
    TripVoucher,
)

DOWNSTREAM_CACHE_TARGETS: tuple[str, ...] = (
    "shelf_mutex_slots",
    "reader_fnv_assigner",
    "dropout_burn_monitor",
)


def initial_breaker_state(
    experiment_id: str,
    layer_id: str,
    catalog_version: int,
    config_hash: str,
) -> BreakerWindowState:
    """Create initial CLOSED breaker state for an experiment."""
    return BreakerWindowState(
        experiment_id=experiment_id,
        layer_id=layer_id,
        state=STATE_CLOSED,
        consecutive_breaches=0,
        cooldown_remaining=0,
        last_trip_reason=TRIP_REASON_NONE,
        catalog_version=catalog_version,
        config_hash=config_hash,
    )


def credit_elapsed_cooldown(
    prior: BreakerWindowState,
    elapsed_windows: int,
) -> BreakerWindowState:
    """Credit cooldown windows that have already elapsed outside an evaluation.

    Late backfill for slow-reading borrows can arrive long after the trip; the
    cooldown windows consumed while waiting for those reports still count.  Each
    credited window applies the same clean-window hysteresis as
    :func:`evaluate_breaker_transition` while ``TRIPPED_CONTROL``:
    ``cooldown_remaining`` decrements and reaching zero returns the state to
    ``CLOSED`` with the trip reason cleared.  The catalog version/hash are left
    untouched because snapshot publication is orchestrated by the read-back
    ramp service, which binds the published routing key afterwards.
    """
    windows = max(0, int(elapsed_windows))
    if windows == 0 or prior.state != STATE_TRIPPED_CONTROL:
        return prior

    remaining = prior.cooldown_remaining
    next_state = prior.state
    trip_reason = prior.last_trip_reason
    for _ in range(windows):
        if next_state != STATE_TRIPPED_CONTROL:
            break
        if remaining > 1:
            remaining -= 1
        else:
            remaining = 0
            next_state = STATE_CLOSED
            trip_reason = TRIP_REASON_NONE
    return replace(
        prior,
        state=next_state,
        cooldown_remaining=remaining,
        last_trip_reason=trip_reason,
    )


def _compute_next_config_hash(
    previous_hash: str,
    experiment_id: str,
    next_state: str,
    trip_reason: str,
    next_version: int,
) -> str:
    return canonical_config_hash(
        {
            "previous_hash": previous_hash,
            "experiment_id": experiment_id,
            "breaker_state": next_state,
            "trip_reason": trip_reason,
            "catalog_version": next_version,
        }
    )


def evaluate_breaker_transition(
    prior: BreakerWindowState,
    dropout_report: ExperimentDropoutReport,
    srm_result: SrmCheckResult | None,
    policy: BreakerPolicy,
    issued_at_utc: str | None = None,
) -> TripEvaluationResult:
    """Advance breaker state machine from dropout & SRM evidence."""
    if prior.state not in (STATE_CLOSED, STATE_WARNING, STATE_TRIPPED_CONTROL):
        raise TripSwitchError(ERR_BREAKER_INVALID_STATE, f"Unknown breaker state {prior.state}")

    treat_m = dropout_report.treatment_metrics
    ctrl_m = dropout_report.control_metrics
    srm_detected = bool(srm_result and srm_result.srm_detected)

    all_treat_dropout_breach = (
        treat_m.bucket_status == BUCKET_ALL_DROPOUT
        and treat_m.borrow_count >= policy.min_borrow_for_all_dropout_trip
        and ctrl_m.bucket_status != BUCKET_ALL_DROPOUT
        and dropout_report.raw_lift > 0.0
    )
    severe_lift_breach = (
        dropout_report.breach_detected
        and dropout_report.cuped_lift >= policy.severe_lift_immediate_trip
    )
    srm_breach = srm_detected and policy.trip_on_srm
    standard_breach = dropout_report.breach_detected

    any_breach = all_treat_dropout_breach or severe_lift_breach or srm_breach or standard_breach
    prev_state = prior.state
    next_state = prev_state
    next_breaches = prior.consecutive_breaches + 1 if any_breach else 0
    next_cooldown = prior.cooldown_remaining
    trip_reason = prior.last_trip_reason

    if prev_state == STATE_TRIPPED_CONTROL:
        if any_breach:
            next_cooldown = policy.cooldown_windows
        elif next_cooldown > 1:
            next_cooldown -= 1
        else:
            # Hysteresis cooldown elapsed cleanly; keep tripped unless explicitly reset,
            # or allow transition to CLOSED only when cooldown hits 0 and no breach.
            next_cooldown = 0
            next_state = STATE_CLOSED
            trip_reason = TRIP_REASON_NONE
    else:
        if all_treat_dropout_breach:
            next_state = STATE_TRIPPED_CONTROL
            next_cooldown = policy.cooldown_windows
            trip_reason = TRIP_REASON_ALL_TREATMENT_DROPOUT
        elif severe_lift_breach:
            next_state = STATE_TRIPPED_CONTROL
            next_cooldown = policy.cooldown_windows
            trip_reason = TRIP_REASON_SEVERE_DROPOUT_LIFT
        elif srm_breach:
            next_state = STATE_TRIPPED_CONTROL
            next_cooldown = policy.cooldown_windows
            trip_reason = TRIP_REASON_SRM_ALLOCATION_SKEW
        elif standard_breach:
            if next_breaches >= policy.consecutive_breaches_to_trip:
                next_state = STATE_TRIPPED_CONTROL
                next_cooldown = policy.cooldown_windows
                trip_reason = TRIP_REASON_CONSECUTIVE_DROPOUT_BREACH
            else:
                next_state = STATE_WARNING
                trip_reason = TRIP_REASON_NONE
        else:
            next_state = STATE_CLOSED
            next_cooldown = 0
            trip_reason = TRIP_REASON_NONE

    state_changed = next_state != prev_state
    routed_to_control = next_state == STATE_TRIPPED_CONTROL
    invalidation_needed = state_changed and (next_state == STATE_TRIPPED_CONTROL or prev_state == STATE_TRIPPED_CONTROL)

    if invalidation_needed:
        next_version = prior.catalog_version + 1
        next_hash = _compute_next_config_hash(
            prior.config_hash,
            prior.experiment_id,
            next_state,
            trip_reason,
            next_version,
        )
    else:
        next_version = prior.catalog_version
        next_hash = prior.config_hash

    updated_state = BreakerWindowState(
        experiment_id=prior.experiment_id,
        layer_id=prior.layer_id,
        state=next_state,
        consecutive_breaches=next_breaches,
        cooldown_remaining=next_cooldown,
        last_trip_reason=trip_reason,
        catalog_version=next_version,
        config_hash=next_hash,
    )

    voucher: TripVoucher | None = None
    if next_state == STATE_TRIPPED_CONTROL and (state_changed or prev_state != STATE_TRIPPED_CONTROL):
        stamp = issued_at_utc or utc_now_iso()
        voucher_digest = canonical_config_hash(
            {
                "experiment_id": prior.experiment_id,
                "layer_id": prior.layer_id,
                "trip_reason": trip_reason,
                "effective_catalog_version": next_version,
                "effective_config_hash": next_hash,
            }
        )
        voucher = TripVoucher(
            voucher_id=f"VOUCH-{voucher_digest[:12].upper()}",
            experiment_id=prior.experiment_id,
            layer_id=prior.layer_id,
            control_variant_id=dropout_report.control_variant_id,
            trip_reason=trip_reason,
            cuped_lift=dropout_report.cuped_lift,
            z_score=dropout_report.z_score,
            srm_p_value=srm_result.p_value if srm_result is not None else None,
            previous_catalog_version=prior.catalog_version,
            previous_config_hash=prior.config_hash,
            effective_catalog_version=next_version,
            effective_config_hash=next_hash,
            invalidated_modules=DOWNSTREAM_CACHE_TARGETS,
            issued_at_utc=stamp,
        )

    return TripEvaluationResult(
        experiment_id=prior.experiment_id,
        layer_id=prior.layer_id,
        previous_state=prev_state,
        current_state=next_state,
        state_changed=state_changed,
        routed_to_control=routed_to_control,
        trip_reason=trip_reason,
        cache_invalidation_required=invalidation_needed,
        next_catalog_version=next_version,
        next_config_hash=next_hash,
        window_state=updated_state,
        voucher=voucher,
    )
