"""Independent contract and TRAP tests for borrow_srm_detector."""

from __future__ import annotations

import math
import unittest

from ebook_ab_breaker.borrow_srm_detector import (
    ERR_INVALID_EXPECTED_WEIGHTS,
    ERR_NEGATIVE_OBSERVATION,
    SRM_DEGENERATE_SINGLE_VARIANT,
    SRM_INSUFFICIENT_OBSERVATIONS,
    SRM_MISMATCH_DETECTED,
    SRM_OK,
    BorrowSrmDetectorService,
    SrmDetectorError,
    VariantTrafficObservation,
)
from ebook_ab_breaker.borrow_srm_detector.srm_chi_square import (
    chi_square_upper_tail_p,
    stable_log_sum_exp,
    stable_softmax,
)
from ebook_ab_breaker.shelf_mutex_slots import SlotInterval, VariantSlotRange


class TestBorrowSrmDetector(unittest.TestCase):
    """Tests for LogSumExp numerical stability, incomplete gamma chi-square p-values, and SRM."""

    def test_log_sum_exp_extreme_logits_no_overflow_or_underflow(self) -> None:
        """Naive math.exp(500) raises OverflowError; stable LogSumExp & softmax match high-prec ref."""
        with self.assertRaises(OverflowError):
            _ = math.exp(750.0)

        extreme_pos = [500.0, 501.0, 499.0]
        lse_pos = stable_log_sum_exp(extreme_pos)
        self.assertTrue(math.isfinite(lse_pos))
        ref_pos = 500.0 + math.log(1.0 + math.e + math.exp(-1.0))
        self.assertAlmostEqual(lse_pos, ref_pos, delta=1e-12)

        extreme_neg = [-500.0, -502.0]
        lse_neg = stable_log_sum_exp(extreme_neg)
        self.assertTrue(math.isfinite(lse_neg))
        ref_neg = -500.0 + math.log(1.0 + math.exp(-2.0))
        self.assertAlmostEqual(lse_neg, ref_neg, delta=1e-12)

        probs = stable_softmax([500.0, 500.0])
        self.assertAlmostEqual(probs[0], 0.5, places=12)
        self.assertAlmostEqual(probs[1], 0.5, places=12)

    def test_chi_square_upper_tail_reference_accuracy(self) -> None:
        """Incomplete gamma chi-square p-value matches closed-form df=2 and df=1 references."""
        # For df=2, P(X^2 >= x) = exp(-x / 2) exactly.
        for x in [0.5, 2.0, 10.0, 50.0, 200.0]:
            expected = math.exp(-0.5 * x)
            actual = chi_square_upper_tail_p(x, df=2)
            self.assertAlmostEqual(actual, expected, delta=1e-12)

        # For df=1, P(X^2 >= x) = erfc(sqrt(x / 2)) exactly.
        for x in [1.0, 3.841458820694124, 10.827566170662733]:
            expected = math.erfc(math.sqrt(0.5 * x))
            actual = chi_square_upper_tail_p(x, df=1)
            self.assertAlmostEqual(actual, expected, delta=1e-11)

        # Extreme chi2=5000 does not produce NaN or crash.
        p_ext = chi_square_upper_tail_p(5000.0, df=3)
        self.assertTrue(math.isfinite(p_ext))
        self.assertEqual(p_ext, 0.0)

    def test_balanced_traffic_passes_srm(self) -> None:
        """50/50 split with 508 vs 492 yields SRM_OK."""
        svc = BorrowSrmDetectorService(alpha=0.001, min_total_observations=50)
        res = svc.check_observations(
            "exp_ok",
            [
                VariantTrafficObservation("ctrl", 508, 5000.0),
                VariantTrafficObservation("treat", 492, 5000.0),
            ],
        )
        self.assertFalse(res.srm_detected)
        self.assertEqual(res.status_code, SRM_OK)
        self.assertGreater(res.p_value, 0.5)

    def test_skewed_traffic_triggers_srm(self) -> None:
        """Heavily skewed 700 vs 300 on 50/50 slot allocation triggers SRM_MISMATCH_DETECTED."""
        svc = BorrowSrmDetectorService(alpha=0.001, min_total_observations=50)
        interval = SlotInterval(
            experiment_id="exp_skew",
            layer_id="layer1",
            slot_start=0,
            slot_end=1000,
            control_variant_id="ctrl",
            variant_ranges=(
                VariantSlotRange("ctrl", 0, 500, is_control=True),
                VariantSlotRange("treat", 500, 1000, is_control=False),
            ),
        )
        res = svc.check_from_slot_interval(interval, {"ctrl": 700, "treat": 300})
        self.assertTrue(res.srm_detected)
        self.assertEqual(res.status_code, SRM_MISMATCH_DETECTED)
        self.assertLess(res.p_value, 1e-10)
        self.assertGreater(res.max_log_odds_deviation, 0.8)

    def test_insufficient_and_single_variant_edge_cases(self) -> None:
        """Low sample count and single-variant configurations return explicit non-failing statuses."""
        svc = BorrowSrmDetectorService(alpha=0.001, min_total_observations=50)
        low = svc.check_observations(
            "exp_low",
            [
                VariantTrafficObservation("ctrl", 10, 0.5),
                VariantTrafficObservation("treat", 2, 0.5),
            ],
        )
        self.assertEqual(low.status_code, SRM_INSUFFICIENT_OBSERVATIONS)
        self.assertFalse(low.srm_detected)

        single = svc.check_observations("exp_single", [VariantTrafficObservation("ctrl", 100, 1.0)])
        self.assertEqual(single.status_code, SRM_DEGENERATE_SINGLE_VARIANT)
        self.assertFalse(single.srm_detected)

    def test_invalid_inputs_raise_structured_errors(self) -> None:
        """Negative counts and zero weights raise SrmDetectorError with explicit codes."""
        svc = BorrowSrmDetectorService()
        with self.assertRaises(SrmDetectorError) as ctx_neg:
            svc.check_observations("exp_bad", [VariantTrafficObservation("ctrl", -1, 0.5)])
        self.assertEqual(ctx_neg.exception.code, ERR_NEGATIVE_OBSERVATION)

        with self.assertRaises(SrmDetectorError) as ctx_wt:
            svc.check_observations("exp_bad", [VariantTrafficObservation("ctrl", 10, 0.0)])
        self.assertEqual(ctx_wt.exception.code, ERR_INVALID_EXPECTED_WEIGHTS)


if __name__ == "__main__":
    unittest.main()
