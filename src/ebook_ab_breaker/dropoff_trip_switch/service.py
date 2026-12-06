"""Public service facade for dropout circuit-breaker orchestration."""

from __future__ import annotations

from ebook_ab_breaker.borrow_srm_detector.contracts import SrmCheckResult
from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey, canonical_config_hash, utc_now_iso
from ebook_ab_breaker.dropout_burn_monitor.contracts import ExperimentDropoutReport

from .contracts import (
    STATE_TRIPPED_CONTROL,
    TRIP_REASON_MANUAL_OVERRIDE,
    BreakerPolicy,
    BreakerWindowState,
    TripEvaluationResult,
    TripVoucher,
)
from .trip_breaker import (
    DOWNSTREAM_CACHE_TARGETS,
    evaluate_breaker_transition,
    initial_breaker_state,
)


class DropoffTripSwitchService:
    """Maintains per-experiment breaker state and emits cache-invalidation vouchers."""

    def __init__(self, policy: BreakerPolicy | None = None) -> None:
        self._policy = policy or BreakerPolicy()
        self._states: dict[str, BreakerWindowState] = {}

    @property
    def policy(self) -> BreakerPolicy:
        return self._policy

    def get_state(self, experiment_id: str) -> BreakerWindowState | None:
        return self._states.get(experiment_id)

    def get_or_init_state(
        self,
        experiment_id: str,
        layer_id: str,
        key: CacheInvalidationKey,
    ) -> BreakerWindowState:
        existing = self._states.get(experiment_id)
        if existing is not None:
            return existing
        state = initial_breaker_state(experiment_id, layer_id, key.catalog_version, key.config_hash)
        self._states[experiment_id] = state
        return state

    def evaluate(
        self,
        layer_id: str,
        dropout_report: ExperimentDropoutReport,
        srm_result: SrmCheckResult | None,
        active_key: CacheInvalidationKey,
        issued_at_utc: str | None = None,
    ) -> TripEvaluationResult:
        """Evaluate dropout + SRM signals and update breaker state."""
        prior = self.get_or_init_state(dropout_report.experiment_id, layer_id, active_key)
        # Synchronize prior version if catalog advanced externally.
        if prior.catalog_version < active_key.catalog_version:
            prior = BreakerWindowState(
                experiment_id=prior.experiment_id,
                layer_id=layer_id,
                state=prior.state,
                consecutive_breaches=prior.consecutive_breaches,
                cooldown_remaining=prior.cooldown_remaining,
                last_trip_reason=prior.last_trip_reason,
                catalog_version=active_key.catalog_version,
                config_hash=active_key.config_hash,
            )
        result = evaluate_breaker_transition(
            prior=prior,
            dropout_report=dropout_report,
            srm_result=srm_result,
            policy=self._policy,
            issued_at_utc=issued_at_utc,
        )
        self._states[dropout_report.experiment_id] = result.window_state
        return result

    def manual_trip_to_control(
        self,
        experiment_id: str,
        layer_id: str,
        control_variant_id: str,
        active_key: CacheInvalidationKey,
    ) -> TripEvaluationResult:
        """Force an experiment into TRIPPED_CONTROL and emit an invalidation voucher."""
        prior = self.get_or_init_state(experiment_id, layer_id, active_key)
        next_version = max(prior.catalog_version, active_key.catalog_version) + 1
        next_hash = canonical_config_hash(
            {
                "previous_hash": active_key.config_hash,
                "experiment_id": experiment_id,
                "state": STATE_TRIPPED_CONTROL,
                "reason": TRIP_REASON_MANUAL_OVERRIDE,
                "version": next_version,
            }
        )
        updated = BreakerWindowState(
            experiment_id=experiment_id,
            layer_id=layer_id,
            state=STATE_TRIPPED_CONTROL,
            consecutive_breaches=max(1, prior.consecutive_breaches),
            cooldown_remaining=self._policy.cooldown_windows,
            last_trip_reason=TRIP_REASON_MANUAL_OVERRIDE,
            catalog_version=next_version,
            config_hash=next_hash,
        )
        self._states[experiment_id] = updated
        voucher = TripVoucher(
            voucher_id=f"VOUCH-{next_hash[:12].upper()}",
            experiment_id=experiment_id,
            layer_id=layer_id,
            control_variant_id=control_variant_id,
            trip_reason=TRIP_REASON_MANUAL_OVERRIDE,
            cuped_lift=0.0,
            z_score=0.0,
            srm_p_value=None,
            previous_catalog_version=active_key.catalog_version,
            previous_config_hash=active_key.config_hash,
            effective_catalog_version=next_version,
            effective_config_hash=next_hash,
            invalidated_modules=DOWNSTREAM_CACHE_TARGETS,
            issued_at_utc=utc_now_iso(),
        )
        return TripEvaluationResult(
            experiment_id=experiment_id,
            layer_id=layer_id,
            previous_state=prior.state,
            current_state=STATE_TRIPPED_CONTROL,
            state_changed=(prior.state != STATE_TRIPPED_CONTROL),
            routed_to_control=True,
            trip_reason=TRIP_REASON_MANUAL_OVERRIDE,
            cache_invalidation_required=True,
            next_catalog_version=next_version,
            next_config_hash=next_hash,
            window_state=updated,
            voucher=voucher,
        )
