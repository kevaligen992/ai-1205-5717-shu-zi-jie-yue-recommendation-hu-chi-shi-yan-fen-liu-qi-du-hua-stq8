"""Independent contract and TRAP tests for dropout_burn_monitor."""

from __future__ import annotations

import math
import unittest

from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey
from ebook_ab_breaker.dropout_burn_monitor import (
    BUCKET_ALL_DROPOUT,
    BUCKET_EMPTY_EXPOSURE,
    BUCKET_ZERO_BORROW,
    DIAG_CUPED_ACTIVE,
    DIAG_CUPED_ZERO_PRE_VARIANCE,
    DIAG_LEAKAGE_FILTERED_POST_EVENTS,
    ERR_STALE_MONITOR_CACHE,
    BorrowOutcomeRecord,
    DropoutBurnMonitorService,
    DropoutMonitorError,
    ReaderHistoryEvent,
)
from ebook_ab_breaker.dropout_burn_monitor.dropout_cuped import (
    WelfordAccumulator,
    WelfordPairAccumulator,
    extract_pre_experiment_covariate,
)


class TestDropoutBurnMonitor(unittest.TestCase):
    """Tests for Welford numerical stability, CUPED leakage prevention, and degenerate buckets."""

    def test_welford_catastrophic_cancellation_avoidance(self) -> None:
        """Naive E[X^2]-E[X]^2 loses precision or turns negative at 1e9 offset; Welford stays exact."""
        vals = [1e9 + 1.0, 1e9 + 2.0, 1e9 + 3.0, 1e9 + 4.0]
        naive_mean = sum(vals) / len(vals)
        naive_mean_sq = sum(v * v for v in vals) / len(vals)
        naive_var = naive_mean_sq - naive_mean * naive_mean
        # At 1e9 offset, naive E[X^2]-E[X]^2 suffers catastrophic cancellation vs exact 5/3 = 1.6666667.
        exact_sample_var = 5.0 / 3.0
        self.assertGreater(abs(naive_var - exact_sample_var), 1.0)

        acc = WelfordAccumulator()
        for v in vals:
            acc.update(v)
        self.assertAlmostEqual(acc.variance(ddof=1), exact_sample_var, delta=1e-12)
        self.assertTrue(math.isfinite(acc.std(ddof=1, eps=1e-12)))

    def test_zero_variance_pre_covariate_safe_cuped(self) -> None:
        """Identical pre-experiment covariates yield theta=0.0 without ZeroDivisionError."""
        records = []
        for i in range(40):
            is_ctrl = i < 20
            records.append(
                BorrowOutcomeRecord(
                    reader_id=f"r_{i}",
                    experiment_id="exp_const_x",
                    variant_id="ctrl" if is_ctrl else "treat",
                    is_control=is_ctrl,
                    exposure_ts=1000,
                    borrowed=True,
                    chapter1_dropout=(i % 4 == 0),
                    history_events=(ReaderHistoryEvent(f"r_{i}", 900, 0.75),),
                )
            )
        svc = DropoutBurnMonitorService(min_sample_size=10)
        key = CacheInvalidationKey(1, "hash_v1")
        report = svc.evaluate_experiment("exp_const_x", records, key)
        self.assertEqual(report.cuped_baseline.diagnostic_code, DIAG_CUPED_ZERO_PRE_VARIANCE)
        self.assertEqual(report.cuped_baseline.theta, 0.0)
        self.assertAlmostEqual(report.cuped_lift, report.raw_lift, places=12)

    def test_pre_experiment_covariate_rejects_post_borrow_leakage(self) -> None:
        """Mutating post-exposure/future history events must never alter covariates or baseline."""
        base_records = []
        mutated_future_records = []
        for i in range(50):
            is_ctrl = i < 25
            pre_score = 0.2 + 0.6 * (i % 5) / 4.0
            pre_ev = ReaderHistoryEvent(f"r_{i}", event_ts=1000, chapter_completion_rate=pre_score)
            post_ev_a = ReaderHistoryEvent(f"r_{i}", event_ts=2000, chapter_completion_rate=0.01)
            post_ev_b = ReaderHistoryEvent(f"r_{i}", event_ts=2000, chapter_completion_rate=0.99)
            drop = (i % 5 == 0) if is_ctrl else (i % 3 == 0)

            base_records.append(
                BorrowOutcomeRecord(
                    f"r_{i}",
                    "exp_leak",
                    "ctrl" if is_ctrl else "treat",
                    is_ctrl,
                    exposure_ts=1500,
                    borrowed=True,
                    chapter1_dropout=drop,
                    history_events=(pre_ev, post_ev_a),
                )
            )
            mutated_future_records.append(
                BorrowOutcomeRecord(
                    f"r_{i}",
                    "exp_leak",
                    "ctrl" if is_ctrl else "treat",
                    is_ctrl,
                    exposure_ts=1500,
                    borrowed=True,
                    chapter1_dropout=drop,
                    history_events=(pre_ev, post_ev_b),
                )
            )

        cov_a, f_a = extract_pre_experiment_covariate(base_records[0].history_events, 1500)
        cov_b, f_b = extract_pre_experiment_covariate(mutated_future_records[0].history_events, 1500)
        self.assertEqual(cov_a, cov_b)
        self.assertEqual(f_a, 1)
        self.assertEqual(f_b, 1)

        svc_a = DropoutBurnMonitorService(min_sample_size=10)
        svc_b = DropoutBurnMonitorService(min_sample_size=10)
        key = CacheInvalidationKey(1, "hash_leak")
        rep_a = svc_a.evaluate_experiment("exp_leak", base_records, key)
        rep_b = svc_b.evaluate_experiment("exp_leak", mutated_future_records, key)
        self.assertIn(DIAG_LEAKAGE_FILTERED_POST_EVENTS, rep_a.diagnostic_codes)
        self.assertEqual(rep_a.cuped_baseline.theta, rep_b.cuped_baseline.theta)
        self.assertEqual(rep_a.cuped_lift, rep_b.cuped_lift)

    def test_zero_borrow_and_empty_exposure_safe(self) -> None:
        """Zero-borrow and empty-exposure buckets return explicit codes without ZeroDivisionError."""
        records = [
            BorrowOutcomeRecord(
                reader_id=f"r_{i}",
                experiment_id="exp_zero",
                variant_id="ctrl" if i < 10 else "treat",
                is_control=(i < 10),
                exposure_ts=1000,
                borrowed=False,
                chapter1_dropout=False,
            )
            for i in range(20)
        ]
        svc = DropoutBurnMonitorService(min_sample_size=5)
        key = CacheInvalidationKey(1, "h1")
        rep = svc.evaluate_experiment("exp_zero", records, key)
        self.assertEqual(rep.control_metrics.bucket_status, BUCKET_ZERO_BORROW)
        self.assertEqual(rep.treatment_metrics.bucket_status, BUCKET_ZERO_BORROW)
        self.assertFalse(rep.breach_detected)
        self.assertEqual(rep.z_score, 0.0)

        empty_rep = svc.evaluate_experiment("exp_missing", records, key)
        self.assertEqual(empty_rep.control_metrics.bucket_status, BUCKET_EMPTY_EXPOSURE)
        self.assertEqual(empty_rep.treatment_metrics.bucket_status, BUCKET_EMPTY_EXPOSURE)

    def test_all_dropout_treatment_bucket_safe_and_positive_z(self) -> None:
        """100% treatment dropout vs low control dropout remains finite with BUCKET_ALL_DROPOUT."""
        records = []
        for i in range(60):
            is_ctrl = i < 30
            records.append(
                BorrowOutcomeRecord(
                    reader_id=f"r_{i}",
                    experiment_id="exp_all_drop",
                    variant_id="ctrl" if is_ctrl else "treat",
                    is_control=is_ctrl,
                    exposure_ts=1000,
                    borrowed=True,
                    chapter1_dropout=(i % 10 == 0) if is_ctrl else True,
                    history_events=(ReaderHistoryEvent(f"r_{i}", 800, 0.5 + 0.01 * (i % 10)),),
                )
            )
        svc = DropoutBurnMonitorService(min_sample_size=20)
        rep = svc.evaluate_experiment("exp_all_drop", records, CacheInvalidationKey(1, "h_drop"))
        self.assertEqual(rep.treatment_metrics.bucket_status, BUCKET_ALL_DROPOUT)
        self.assertTrue(math.isfinite(rep.z_score))
        self.assertGreater(rep.z_score, 2.33)
        self.assertTrue(rep.breach_detected)

    def test_cuped_reduces_variance_on_correlated_pre_history(self) -> None:
        """Correlated pre-experiment completion reduces CUPED outcome variance vs raw variance."""
        records = []
        for i in range(80):
            is_ctrl = i < 40
            pre = 0.1 + 0.8 * ((i % 20) / 19.0)
            # Low pre-completion strongly predicts dropout.
            drop = pre < 0.45
            records.append(
                BorrowOutcomeRecord(
                    reader_id=f"r_{i}",
                    experiment_id="exp_vrr",
                    variant_id="ctrl" if is_ctrl else "treat",
                    is_control=is_ctrl,
                    exposure_ts=2000,
                    borrowed=True,
                    chapter1_dropout=drop,
                    history_events=(ReaderHistoryEvent(f"r_{i}", 1500, pre),),
                )
            )
        svc = DropoutBurnMonitorService(min_sample_size=20)
        rep = svc.evaluate_experiment("exp_vrr", records, CacheInvalidationKey(1, "h_vrr"))
        self.assertEqual(rep.cuped_baseline.diagnostic_code, DIAG_CUPED_ACTIVE)
        self.assertLess(rep.cuped_baseline.theta, 0.0)
        self.assertGreater(rep.control_metrics.variance_reduction_ratio, 0.4)
        self.assertLess(rep.control_metrics.cuped_variance, rep.control_metrics.raw_variance)

    def test_version_change_invalidates_cached_cuped_baseline(self) -> None:
        """Changing (catalog_version, config_hash) evicts cached CUPED baseline and rejects mismatch."""
        svc = DropoutBurnMonitorService(min_sample_size=5)
        k1 = CacheInvalidationKey(1, "hash_1")
        k2 = CacheInvalidationKey(2, "hash_2")
        recs_v1 = [
            BorrowOutcomeRecord(
                f"r_{i}",
                "exp_cache",
                "ctrl",
                True,
                1000,
                True,
                (i % 2 == 0),
                (ReaderHistoryEvent(f"r_{i}", 800, 0.2 + 0.1 * i),),
            )
            for i in range(10)
        ]
        b1 = svc.fit_or_get_baseline("exp_cache", recs_v1, k1)
        self.assertEqual(b1.catalog_version, 1)
        self.assertEqual(svc.cache_invalidations, 0)

        changed = svc.sync_version("exp_cache", k2)
        self.assertTrue(changed)
        self.assertEqual(svc.cache_invalidations, 1)

        with self.assertRaises(DropoutMonitorError) as ctx:
            svc.evaluate_experiment("exp_cache", recs_v1, k2, expected_key=k1)
        self.assertEqual(ctx.exception.code, ERR_STALE_MONITOR_CACHE)

        # WelfordPairAccumulator sanity
        wp = WelfordPairAccumulator()
        for x, y in [(1.0, 2.0), (2.0, 4.0), (3.0, 6.0)]:
            wp.update(x, y)
        self.assertAlmostEqual(wp.cov_xy(), 2.0, places=12)


if __name__ == "__main__":
    unittest.main()
