"""Public service facade for borrow traffic SRM checking."""

from __future__ import annotations

from typing import Mapping, Sequence

from ebook_ab_breaker.shelf_mutex_slots.contracts import SlotInterval

from .contracts import SrmCheckResult, VariantTrafficObservation
from .srm_chi_square import evaluate_srm, stable_log_sum_exp, stable_softmax


class BorrowSrmDetectorService:
    """Runs Sample Ratio Mismatch diagnostics against mutex slot intervals."""

    def __init__(self, alpha: float = 0.001, min_total_observations: int = 50) -> None:
        self._alpha = alpha
        self._min_total_observations = min_total_observations

    def check_observations(
        self,
        experiment_id: str,
        observations: Sequence[VariantTrafficObservation],
        alpha: float | None = None,
    ) -> SrmCheckResult:
        """Run Pearson chi-square & G-test SRM check on explicit variant observations."""
        return evaluate_srm(
            experiment_id=experiment_id,
            observations=observations,
            alpha=self._alpha if alpha is None else alpha,
            min_total_observations=self._min_total_observations,
        )

    def check_from_slot_interval(
        self,
        interval: SlotInterval,
        observed_counts: Mapping[str, int],
        alpha: float | None = None,
    ) -> SrmCheckResult:
        """Derive expected weights from half-open slot ranges and evaluate SRM."""
        observations = [
            VariantTrafficObservation(
                variant_id=vr.variant_id,
                observed_count=int(observed_counts.get(vr.variant_id, 0)),
                expected_slot_weight=float(vr.slot_count),
            )
            for vr in interval.variant_ranges
        ]
        return self.check_observations(interval.experiment_id, observations, alpha=alpha)

    def normalize_log_odds_weights(self, logits: Sequence[float]) -> tuple[float, ...]:
        """Expose LogSumExp-stabilized variant probability normalization."""
        _ = stable_log_sum_exp(logits)
        return stable_softmax(logits)
