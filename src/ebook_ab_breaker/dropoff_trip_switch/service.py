"""Public service facade for dropout circuit-breaker orchestration."""

from __future__ import annotations

from ebook_ab_breaker.borrow_srm_detector.contracts import SrmCheckResult
from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey, canonical_config_hash, utc_now_iso
from ebook_ab_breaker.dropout_burn_monitor.contracts import ExperimentDropoutReport

from .contracts import (
    ERR_BREAKER_INVALID_STATE,
    STATE_TRIPPED_CONTROL,
    TRIP_REASON_BACKFILL_LATE_BREACH,
    TRIP_REASON_MANUAL_OVERRIDE,
    BreakerPolicy,
    BreakerWindowState,
    TripEvaluationResult,
    TripSwitchError,
    TripVoucher,
)
from .trip_breaker import (
    DOWNSTREAM_CACHE_TARGETS,
    credit_elapsed_cooldown,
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

    def list_states(self, layer_id: str | None = None) -> tuple[BreakerWindowState, ...]:
        """Return all in-memory breaker states, optionally filtered by layer."""
        states = tuple(self._states.values())
        if layer_id is None:
            return states
        return tuple(state for state in states if state.layer_id == layer_id)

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

    def credit_elapsed_windows(self, experiment_id: str, elapsed_windows: int) -> BreakerWindowState:
        """Credit already-elapsed cooldown windows (e.g. consumed by slow-read lag).

        Updates the in-memory breaker state in place and returns the new snapshot.
        The catalog routing key is not advanced here; the read-back orchestrator
        publishes/restores the matching snapshot and then calls
        :meth:`bind_active_key`.
        """
        prior = self._states.get(experiment_id)
        if prior is None:
            raise TripSwitchError(
                ERR_BREAKER_INVALID_STATE,
                f"No breaker state initialized for experiment {experiment_id}",
            )
        updated = credit_elapsed_cooldown(prior, elapsed_windows)
        self._states[experiment_id] = updated
        return updated

    def bind_active_key(
        self,
        experiment_id: str,
        key: CacheInvalidationKey,
        layer_id: str | None = None,
    ) -> BreakerWindowState:
        """Bind the breaker conclusion to the exact published routing key.

        After the read-back orchestrator publishes a trip/restore snapshot it
        calls this so that the breaker state consumed by traffic splitting uses
        the same ``(catalog_version, config_hash)`` as the slot snapshot and the
        dropout evaluation that produced the conclusion.
        """
        prior = self._states.get(experiment_id)
        if prior is None:
            if layer_id is None:
                raise TripSwitchError(
                    ERR_BREAKER_INVALID_STATE,
                    f"No breaker state initialized for experiment {experiment_id}",
                )
            updated = initial_breaker_state(experiment_id, layer_id, key.catalog_version, key.config_hash)
        else:
            updated = BreakerWindowState(
                experiment_id=prior.experiment_id,
                layer_id=layer_id or prior.layer_id,
                state=prior.state,
                consecutive_breaches=prior.consecutive_breaches,
                cooldown_remaining=prior.cooldown_remaining,
                last_trip_reason=prior.last_trip_reason,
                catalog_version=key.catalog_version,
                config_hash=key.config_hash,
            )
        self._states[experiment_id] = updated
        return updated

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
        return self.force_trip_to_control(
            experiment_id=experiment_id,
            layer_id=layer_id,
            control_variant_id=control_variant_id,
            active_key=active_key,
            reason=TRIP_REASON_MANUAL_OVERRIDE,
        )

    def force_trip_to_control(
        self,
        experiment_id: str,
        layer_id: str,
        control_variant_id: str,
        active_key: CacheInvalidationKey,
        reason: str = TRIP_REASON_BACKFILL_LATE_BREACH,
        cuped_lift: float = 0.0,
        z_score: float = 0.0,
        srm_p_value: float | None = None,
    ) -> TripEvaluationResult:
        """Force TRIPPED_CONTROL with an explicit reason and optional evaluation evidence.

        Used by the late-backfill read-back orchestrator when old-version samples
        reveal risk that must keep the experiment stopped even if the cooldown
        clock had elapsed.  Always advances the composite key and issues a voucher
        so the routing conclusion is auditable and version-correlated.
        """
        prior = self.get_or_init_state(experiment_id, layer_id, active_key)
        next_version = max(prior.catalog_version, active_key.catalog_version) + 1
        next_hash = canonical_config_hash(
            {
                "previous_hash": active_key.config_hash,
                "experiment_id": experiment_id,
                "state": STATE_TRIPPED_CONTROL,
                "reason": reason,
                "version": next_version,
            }
        )
        updated = BreakerWindowState(
            experiment_id=experiment_id,
            layer_id=layer_id,
            state=STATE_TRIPPED_CONTROL,
            consecutive_breaches=max(1, prior.consecutive_breaches),
            cooldown_remaining=self._policy.cooldown_windows,
            last_trip_reason=reason,
            catalog_version=next_version,
            config_hash=next_hash,
        )
        self._states[experiment_id] = updated
        voucher = TripVoucher(
            voucher_id=f"VOUCH-{next_hash[:12].upper()}",
            experiment_id=experiment_id,
            layer_id=layer_id,
            control_variant_id=control_variant_id,
            trip_reason=reason,
            cuped_lift=cuped_lift,
            z_score=z_score,
            srm_p_value=srm_p_value,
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
            trip_reason=reason,
            cache_invalidation_required=True,
            next_catalog_version=next_version,
            next_config_hash=next_hash,
            window_state=updated,
            voucher=voucher,
        )
