"""Independent contract and TRAP tests for shelf_mutex_slots."""

from __future__ import annotations

import random
import unittest
from decimal import Decimal

from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey
from ebook_ab_breaker.shelf_mutex_slots import (
    ERR_SLOT_OVERLAP,
    ERR_SLOT_RANGE_INVALID,
    ERR_STALE_CONFIG_HASH,
    ERR_TRAFFIC_RATIO_INVALID,
    ExperimentDemand,
    ShelfMutexSlotsService,
    SlotAllocationError,
    SlotInterval,
    TargetingRule,
    VariantSlotRange,
    VariantWeight,
)
from ebook_ab_breaker.shelf_mutex_slots.mutex_allocator import (
    arbitrate_targeting_rules,
    hamilton_largest_remainder,
    validate_half_open_intervals,
)


class TestShelfMutexSlots(unittest.TestCase):
    """Contract and boundary tests for slot allocation, Hamilton conservation, and rule priority."""

    def _two_variants(self) -> tuple[VariantWeight, ...]:
        return (
            VariantWeight("control", 0.5, is_control=True),
            VariantWeight("treat", 0.5, is_control=False),
        )

    def test_hamilton_slot_conservation_exact(self) -> None:
        """Naive round() loses slots on 1/3 splits; Hamilton conserves exact 10000 total."""
        demands = [
            ExperimentDemand("exp_a", "layer1", 0.3333, self._two_variants()),
            ExperimentDemand("exp_b", "layer1", 0.3333, self._two_variants()),
            ExperimentDemand("exp_c", "layer1", 0.3334, self._two_variants()),
        ]
        # Naive independent rounding of 3333.33 / 3333.33 / 3333.33 yields 9999 instead of 10000.
        weights = [("w1", Decimal("1")), ("w2", Decimal("1")), ("w3", Decimal("1"))]
        naive_sum = sum(round(10000 / 3) for _ in range(3))
        self.assertEqual(naive_sum, 9999)

        hamilton = hamilton_largest_remainder(weights, 10000)
        self.assertEqual(sum(hamilton.values()), 10000)
        self.assertEqual(sorted(hamilton.values()), [3333, 3333, 3334])

        svc = ShelfMutexSlotsService()
        snap = svc.allocate_layer("layer1", demands, total_slots=10000)
        self.assertEqual(snap.conserved_slot_sum, 10000)
        self.assertEqual(sum(iv.slot_count for iv in snap.intervals), 10000)
        for iv in snap.intervals:
            self.assertEqual(sum(vr.slot_count for vr in iv.variant_ranges), iv.slot_count)

    def test_half_open_intervals_adjacent_zero_overlap(self) -> None:
        """Adjacent [0, 500) and [500, 1000) share no slot and reject closed-end overlaps."""
        svc = ShelfMutexSlotsService()
        demands = [
            ExperimentDemand("exp_left", "layer1", 0.05, self._two_variants(), pinned_range=(0, 500)),
            ExperimentDemand("exp_right", "layer1", 0.05, self._two_variants(), pinned_range=(500, 1000)),
        ]
        snap = svc.allocate_layer("layer1", demands, total_slots=1000)
        self.assertEqual(snap.conserved_slot_sum, 1000)
        iv_499, _ = svc.lookup_slot("layer1", 499)
        iv_500, _ = svc.lookup_slot("layer1", 500)
        self.assertIsNotNone(iv_499)
        self.assertIsNotNone(iv_500)
        assert iv_499 is not None and iv_500 is not None
        self.assertEqual(iv_499.experiment_id, "exp_left")
        self.assertEqual(iv_500.experiment_id, "exp_right")

    def test_overlapping_intervals_rejected(self) -> None:
        """Overlapping intervals [0, 501) and [500, 1000) must raise ERR_SLOT_OVERLAP."""
        iv1 = SlotInterval(
            "exp_a",
            "layer1",
            0,
            501,
            "control",
            (VariantSlotRange("control", 0, 501, True),),
        )
        iv2 = SlotInterval(
            "exp_b",
            "layer1",
            500,
            1000,
            "control",
            (VariantSlotRange("control", 500, 1000, True),),
        )
        with self.assertRaises(SlotAllocationError) as ctx:
            validate_half_open_intervals([iv1, iv2], total_slots=1000)
        self.assertEqual(ctx.exception.code, ERR_SLOT_OVERLAP)

    def test_rule_priority_arbitration_order_invariant(self) -> None:
        """Arbitrated winner must be invariant under arbitrary input rule permutation."""
        rules = [
            TargetingRule("r_low", "layer1", "new_borrower", "exp_a", priority_score=30, rule_type="standard_ab"),
            TargetingRule("r_high_std", "layer1", "new_borrower", "exp_b", priority_score=80, rule_type="standard_ab"),
            TargetingRule(
                "r_high_white",
                "layer1",
                "new_borrower",
                "exp_c",
                priority_score=80,
                rule_type="curation_whitelist",
            ),
            TargetingRule("r_emerg", "layer1", "new_borrower", "exp_d", priority_score=80, rule_type="emergency_pin"),
        ]
        baseline_winners, baseline_conflicts = arbitrate_targeting_rules(rules)
        self.assertEqual(baseline_winners[0].rule_id, "r_emerg")
        self.assertEqual(len(baseline_conflicts), 1)
        self.assertEqual(set(baseline_conflicts[0].losing_rule_ids), {"r_high_white", "r_high_std", "r_low"})

        rng = random.Random(42)
        for _ in range(10):
            shuffled = list(rules)
            rng.shuffle(shuffled)
            w, c = arbitrate_targeting_rules(shuffled)
            self.assertEqual(w[0].rule_id, baseline_winners[0].rule_id)
            self.assertEqual(c[0].winning_rule_id, "r_emerg")

    def test_traffic_ratio_overflow_rejected(self) -> None:
        """Traffic sum > 1.0 across pinned + dynamic demands raises ERR_TRAFFIC_RATIO_INVALID."""
        svc = ShelfMutexSlotsService()
        demands = [
            ExperimentDemand("exp_a", "layer1", 0.6, self._two_variants()),
            ExperimentDemand("exp_b", "layer1", 0.5, self._two_variants()),
        ]
        with self.assertRaises(SlotAllocationError) as ctx:
            svc.allocate_layer("layer1", demands)
        self.assertEqual(ctx.exception.code, ERR_TRAFFIC_RATIO_INVALID)

    def test_lookup_out_of_bounds_rejected(self) -> None:
        """Slot index equal to total_slots (10000) is excluded by half-open [0, 10000)."""
        svc = ShelfMutexSlotsService()
        demands = [ExperimentDemand("exp_a", "layer1", 1.0, self._two_variants())]
        svc.allocate_layer("layer1", demands, total_slots=10000)
        with self.assertRaises(SlotAllocationError) as ctx:
            svc.lookup_slot("layer1", 10000)
        self.assertEqual(ctx.exception.code, ERR_SLOT_RANGE_INVALID)

    def test_breaker_trip_bumps_hash_and_rejects_stale_key(self) -> None:
        """Tripping an experiment bumps (catalog_version, config_hash) and rejects stale keys."""
        svc = ShelfMutexSlotsService()
        demands = [ExperimentDemand("exp_a", "layer1", 1.0, self._two_variants())]
        snap_v1 = svc.allocate_layer("layer1", demands, total_slots=1000, catalog_version=1)
        stale_key = CacheInvalidationKey(snap_v1.catalog_version, snap_v1.config_hash)

        snap_v2 = svc.apply_breaker_trip("layer1", {"exp_a"}, new_catalog_version=2)
        self.assertEqual(snap_v2.catalog_version, 2)
        self.assertNotEqual(snap_v2.config_hash, snap_v1.config_hash)
        with self.assertRaises(SlotAllocationError) as ctx:
            svc.lookup_slot("layer1", 100, expected_key=stale_key)
        self.assertEqual(ctx.exception.code, ERR_STALE_CONFIG_HASH)
        _, vr = svc.lookup_slot("layer1", 999, expected_key=CacheInvalidationKey(2, snap_v2.config_hash))
        self.assertIsNotNone(vr)
        assert vr is not None
        self.assertEqual(vr.variant_id, "control")


if __name__ == "__main__":
    unittest.main()
