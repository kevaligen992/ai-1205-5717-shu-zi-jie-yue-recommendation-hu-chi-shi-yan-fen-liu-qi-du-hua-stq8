"""Independent contract and TRAP tests for dropoff_trip_switch."""

from __future__ import annotations

import unittest

from ebook_ab_breaker.borrow_srm_detector import SRM_MISMATCH_DETECTED, SRM_OK, SrmCheckResult
from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey
from ebook_ab_breaker.dropoff_trip_switch import (
    ERR_BREAKER_INVALID_STATE,
    STATE_CLOSED,
    STATE_TRIPPED_CONTROL,
    STATE_WARNING,
    TRIP_REASON_ALL_TREATMENT_DROPOUT,
    TRIP_REASON_CONSECUTIVE_DROPOUT_BREACH,
    TRIP_REASON_MANUAL_OVERRIDE,
    TRIP_REASON_SEVERE_DROPOUT_LIFT,
    TRIP_REASON_SRM_ALLOCATION_SKEW,
    BreakerPolicy,
    BreakerWindowState,
    DropoffTripSwitchService,
    TripSwitchError,
)
from ebook_ab_breaker.dropoff_trip_switch.trip_breaker import evaluate_breaker_transition
from ebook_ab_breaker.dropout_burn_monitor import (
    BUCKET_ALL_DROPOUT,
    BUCKET_OK,
    DIAG_CUPED_ACTIVE,
    CupedBaselineStats,
    ExperimentDropoutReport,
    VariantDropoutMetrics,
)


def _make_dropout_report(
    exp_id: str = "exp_1",
    cuped_lift: float = 0.0,
    z_score: float = 0.0,
    breach: bool = False,
    treat_status: str = BUCKET_OK,
    treat_borrows: int = 100,
) -> ExperimentDropoutReport:
    ctrl = VariantDropoutMetrics(
        exp_id, "ctrl", True, 120, 100, 20, 0.20, 0.20, 0.16, 0.12, 0.25, 0.13, 0.29, BUCKET_OK, 0
    )
    treat_dropouts = treat_borrows if treat_status == BUCKET_ALL_DROPOUT else int(round(treat_borrows * (0.20 + cuped_lift)))
    treat_rate = treat_dropouts / max(1, treat_borrows)
    treat = VariantDropoutMetrics(
        exp_id,
        "treat",
        False,
        120,
        treat_borrows,
        treat_dropouts,
        treat_rate,
        0.20 + cuped_lift,
        0.16,
        0.12,
        0.25,
        0.15,
        0.45,
        treat_status,
        0,
    )
    baseline = CupedBaselineStats(exp_id, 1, "h1", 100, 0.6, 0.04, 0.2, 0.16, -0.02, -0.5, 0, DIAG_CUPED_ACTIVE)
    return ExperimentDropoutReport(
        experiment_id=exp_id,
        control_variant_id="ctrl",
        treatment_variant_id="treat",
        catalog_version=1,
        config_hash="h1",
        control_metrics=ctrl,
        treatment_metrics=treat,
        cuped_baseline=baseline,
        raw_lift=treat_rate - 0.20,
        cuped_lift=cuped_lift,
        cuped_se=0.04,
        z_score=z_score,
        p_value_one_sided=0.001 if breach else 0.5,
        breach_detected=breach,
        diagnostic_codes=(DIAG_CUPED_ACTIVE,),
    )


def _make_srm(exp_id: str = "exp_1", detected: bool = False) -> SrmCheckResult:
    return SrmCheckResult(
        experiment_id=exp_id,
        total_observed=200,
        degrees_of_freedom=1,
        chi_square_stat=30.0 if detected else 0.2,
        g_test_stat=30.0 if detected else 0.2,
        p_value=1e-8 if detected else 0.65,
        g_test_p_value=1e-8 if detected else 0.65,
        alpha=0.001,
        srm_detected=detected,
        status_code=SRM_MISMATCH_DETECTED if detected else SRM_OK,
        expected_ratios={"ctrl": 0.5, "treat": 0.5},
        observed_ratios={"ctrl": 0.75 if detected else 0.51, "treat": 0.25 if detected else 0.49},
        max_log_odds_deviation=1.0 if detected else 0.04,
    )


class TestDropoffTripSwitch(unittest.TestCase):
    """Tests for breaker transitions, hysteresis, vouchers, and cache invalidation tokens."""

    def test_consecutive_breaches_warning_then_trip(self) -> None:
        """Moderate breach transitions CLOSED -> WARNING -> TRIPPED_CONTROL with voucher."""
        svc = DropoffTripSwitchService(BreakerPolicy(consecutive_breaches_to_trip=2, cooldown_windows=2))
        key = CacheInvalidationKey(1, "cfg_v1")
        rep = _make_dropout_report(cuped_lift=0.06, z_score=2.6, breach=True)
        srm = _make_srm(detected=False)

        r1 = svc.evaluate("layer1", rep, srm, key)
        self.assertEqual(r1.current_state, STATE_WARNING)
        self.assertFalse(r1.routed_to_control)
        self.assertIsNone(r1.voucher)

        r2 = svc.evaluate("layer1", rep, srm, key)
        self.assertEqual(r2.current_state, STATE_TRIPPED_CONTROL)
        self.assertTrue(r2.routed_to_control)
        self.assertEqual(r2.trip_reason, TRIP_REASON_CONSECUTIVE_DROPOUT_BREACH)
        self.assertTrue(r2.cache_invalidation_required)
        self.assertEqual(r2.next_catalog_version, 2)
        self.assertNotEqual(r2.next_config_hash, "cfg_v1")
        self.assertIsNotNone(r2.voucher)
        assert r2.voucher is not None
        self.assertEqual(
            r2.voucher.invalidated_modules,
            ("shelf_mutex_slots", "reader_fnv_assigner", "dropout_burn_monitor"),
        )

    def test_severe_lift_immediate_trip(self) -> None:
        """Severe chapter-1 dropout lift >= 0.12 trips immediately and emits invalidation key."""
        svc = DropoffTripSwitchService(BreakerPolicy(consecutive_breaches_to_trip=3, severe_lift_immediate_trip=0.12))
        rep = _make_dropout_report(cuped_lift=0.15, z_score=4.2, breach=True)
        res = svc.evaluate("layer1", rep, _make_srm(detected=False), CacheInvalidationKey(1, "h_init"))
        self.assertEqual(res.current_state, STATE_TRIPPED_CONTROL)
        self.assertEqual(res.trip_reason, TRIP_REASON_SEVERE_DROPOUT_LIFT)
        self.assertTrue(res.cache_invalidation_required)
        self.assertIsNotNone(res.voucher)

    def test_all_treatment_dropout_triggers_immediate_trip(self) -> None:
        """100% treatment dropout bucket immediately trips to control."""
        svc = DropoffTripSwitchService(BreakerPolicy(min_borrow_for_all_dropout_trip=20))
        rep = _make_dropout_report(cuped_lift=0.80, z_score=10.0, breach=True, treat_status=BUCKET_ALL_DROPOUT, treat_borrows=25)
        res = svc.evaluate("layer1", rep, None, CacheInvalidationKey(1, "h_all"))
        self.assertEqual(res.current_state, STATE_TRIPPED_CONTROL)
        self.assertEqual(res.trip_reason, TRIP_REASON_ALL_TREATMENT_DROPOUT)

    def test_srm_skew_trips_breaker(self) -> None:
        """SRM mismatch trips breaker with TRIP_REASON_SRM_ALLOCATION_SKEW."""
        svc = DropoffTripSwitchService(BreakerPolicy(trip_on_srm=True))
        rep = _make_dropout_report(cuped_lift=0.0, z_score=0.0, breach=False)
        res = svc.evaluate("layer1", rep, _make_srm(detected=True), CacheInvalidationKey(1, "h_srm"))
        self.assertEqual(res.current_state, STATE_TRIPPED_CONTROL)
        self.assertEqual(res.trip_reason, TRIP_REASON_SRM_ALLOCATION_SKEW)

    def test_cooldown_hysteresis_before_recovery(self) -> None:
        """Tripped breaker stays TRIPPED_CONTROL during cooldown windows before recovering to CLOSED."""
        svc = DropoffTripSwitchService(BreakerPolicy(cooldown_windows=2, severe_lift_immediate_trip=0.12))
        key = CacheInvalidationKey(1, "h_cool")
        bad = _make_dropout_report(cuped_lift=0.20, z_score=5.0, breach=True)
        good = _make_dropout_report(cuped_lift=0.0, z_score=0.1, breach=False)

        r_trip = svc.evaluate("layer1", bad, None, key)
        self.assertEqual(r_trip.current_state, STATE_TRIPPED_CONTROL)
        next_key = CacheInvalidationKey(r_trip.next_catalog_version, r_trip.next_config_hash)

        r_cool1 = svc.evaluate("layer1", good, None, next_key)
        self.assertEqual(r_cool1.current_state, STATE_TRIPPED_CONTROL)
        self.assertTrue(r_cool1.routed_to_control)

        r_recover = svc.evaluate("layer1", good, None, next_key)
        self.assertEqual(r_recover.current_state, STATE_CLOSED)
        self.assertFalse(r_recover.routed_to_control)

    def test_manual_trip_and_invalid_state_error(self) -> None:
        """Manual override emits valid voucher; invalid state string raises ERR_BREAKER_INVALID_STATE."""
        svc = DropoffTripSwitchService()
        res = svc.manual_trip_to_control("exp_1", "layer1", "ctrl", CacheInvalidationKey(3, "h3"))
        self.assertEqual(res.trip_reason, TRIP_REASON_MANUAL_OVERRIDE)
        self.assertEqual(res.next_catalog_version, 4)
        self.assertIsNotNone(res.voucher)

        bad_state = BreakerWindowState("exp_1", "layer1", "UNKNOWN", 0, 0, "NONE", 1, "h")
        with self.assertRaises(TripSwitchError) as ctx:
            evaluate_breaker_transition(bad_state, _make_dropout_report(), None, BreakerPolicy())
        self.assertEqual(ctx.exception.code, ERR_BREAKER_INVALID_STATE)


if __name__ == "__main__":
    unittest.main()
