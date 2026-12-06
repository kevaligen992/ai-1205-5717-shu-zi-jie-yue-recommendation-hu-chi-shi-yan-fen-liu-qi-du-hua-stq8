"""Public service facade for CUPED chapter-1 dropout monitoring with cache invalidation."""

from __future__ import annotations

from typing import Sequence

from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey

from .contracts import (
    ERR_STALE_MONITOR_CACHE,
    BorrowOutcomeRecord,
    CupedBaselineStats,
    DropoutMonitorError,
    ExperimentDropoutReport,
)
from .dropout_cuped import evaluate_experiment_dropout, fit_cuped_baseline


class DropoutBurnMonitorService:
    """Monitors chapter-1 dropout rate with frozen pre-experiment CUPED baselines."""

    def __init__(
        self,
        eps: float = 1e-9,
        min_sample_size: int = 20,
        dropout_lift_trip_threshold: float = 0.04,
        z_trip_threshold: float = 2.3263478740408408,
    ) -> None:
        self._eps = eps
        self._min_sample_size = min_sample_size
        self._dropout_lift_trip_threshold = dropout_lift_trip_threshold
        self._z_trip_threshold = z_trip_threshold
        self._baseline_cache: dict[str, CupedBaselineStats] = {}
        self._active_keys: dict[str, CacheInvalidationKey] = {}
        self._cache_invalidations: int = 0

    @property
    def cache_invalidations(self) -> int:
        return self._cache_invalidations

    def sync_version(self, experiment_id: str, key: CacheInvalidationKey) -> bool:
        """Invalidate cached baseline if (catalog_version, config_hash) changed."""
        old_key = self._active_keys.get(experiment_id)
        if old_key is not None and not old_key.matches(key):
            self._baseline_cache.pop(experiment_id, None)
            self._active_keys[experiment_id] = key
            self._cache_invalidations += 1
            return True
        self._active_keys[experiment_id] = key
        return False

    def fit_or_get_baseline(
        self,
        experiment_id: str,
        control_records: Sequence[BorrowOutcomeRecord],
        key: CacheInvalidationKey,
    ) -> CupedBaselineStats:
        """Return version-matched CUPED baseline or fit a fresh one from control pre-history."""
        self.sync_version(experiment_id, key)
        cached = self._baseline_cache.get(experiment_id)
        if cached is not None:
            return cached
        baseline = fit_cuped_baseline(
            control_records=control_records,
            experiment_id=experiment_id,
            catalog_version=key.catalog_version,
            config_hash=key.config_hash,
            eps=self._eps,
            min_samples=min(self._min_sample_size, 5),
        )
        self._baseline_cache[experiment_id] = baseline
        return baseline

    def evaluate_experiment(
        self,
        experiment_id: str,
        records: Sequence[BorrowOutcomeRecord],
        key: CacheInvalidationKey,
        expected_key: CacheInvalidationKey | None = None,
    ) -> ExperimentDropoutReport:
        """Evaluate chapter-1 dropout guardrail for an experiment under active cache key."""
        if expected_key is not None and not expected_key.matches(key):
            raise DropoutMonitorError(
                ERR_STALE_MONITOR_CACHE,
                f"Monitor key {key.token()} mismatches expected {expected_key.token()}",
            )
        control_records = [r for r in records if r.experiment_id == experiment_id and r.is_control]
        baseline = self.fit_or_get_baseline(experiment_id, control_records, key)
        return evaluate_experiment_dropout(
            experiment_id=experiment_id,
            records=records,
            catalog_version=key.catalog_version,
            config_hash=key.config_hash,
            frozen_baseline=baseline,
            eps=self._eps,
            min_sample_size=self._min_sample_size,
            dropout_lift_trip_threshold=self._dropout_lift_trip_threshold,
            z_trip_threshold=self._z_trip_threshold,
        )

    def evaluate_versioned_cohort(
        self,
        experiment_id: str,
        records: Sequence[BorrowOutcomeRecord],
        borrow_key: CacheInvalidationKey,
    ) -> ExperimentDropoutReport:
        """Evaluate a late/backfill cohort attributed to the borrow-time version.

        Late samples can arrive after the breaker already advanced the active
        ``(catalog_version, config_hash)`` key.  This path evaluates the cohort
        under its *borrow-time* key and fits its CUPED baseline from the cohort's
        own control records, without touching or evicting the active-version
        baseline cache used by the real-time pipeline.  Stale-key rejection never
        applies here: accepting delayed samples is the point of the backfill path.
        """
        cohort_records = [r for r in records if r.experiment_id == experiment_id]
        control_records = [r for r in cohort_records if r.is_control]
        baseline = fit_cuped_baseline(
            control_records=control_records,
            experiment_id=experiment_id,
            catalog_version=borrow_key.catalog_version,
            config_hash=borrow_key.config_hash,
            eps=self._eps,
            min_samples=min(self._min_sample_size, 5),
        )
        return evaluate_experiment_dropout(
            experiment_id=experiment_id,
            records=cohort_records,
            catalog_version=borrow_key.catalog_version,
            config_hash=borrow_key.config_hash,
            frozen_baseline=baseline,
            eps=self._eps,
            min_sample_size=self._min_sample_size,
            dropout_lift_trip_threshold=self._dropout_lift_trip_threshold,
            z_trip_threshold=self._z_trip_threshold,
        )

    def accept_late_samples(
        self,
        experiment_id: str,
        records: Sequence[BorrowOutcomeRecord],
        borrow_key: CacheInvalidationKey,
    ) -> ExperimentDropoutReport:
        """Domain-language alias for :meth:`evaluate_versioned_cohort`."""
        return self.evaluate_versioned_cohort(experiment_id, records, borrow_key)

    def invalidate_all(self) -> None:
        """Evict all cached CUPED baselines upon global catalog or breaker reset."""
        self._baseline_cache.clear()
        self._active_keys.clear()
        self._cache_invalidations += 1
