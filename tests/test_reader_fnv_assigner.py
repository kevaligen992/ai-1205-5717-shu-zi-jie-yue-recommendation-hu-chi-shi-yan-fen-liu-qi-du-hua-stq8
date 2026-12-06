"""Independent contract and TRAP tests for reader_fnv_assigner."""

from __future__ import annotations

import unittest

from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey
from ebook_ab_breaker.reader_fnv_assigner import (
    ERR_EMPTY_READER_ID,
    ERR_STALE_ASSIGNER_CACHE,
    REASON_BREAKER_TRIPPED_TO_CONTROL,
    REASON_MUTEX_SLOT_MATCH,
    REASON_RULE_OVERRIDE,
    REASON_UNALLOCATED_SLOT,
    ReaderAssignerError,
    ReaderAssignmentRequest,
    ReaderFnvAssignerService,
)
from ebook_ab_breaker.reader_fnv_assigner.fnv_bucketer import fnv1a_64
from ebook_ab_breaker.shelf_mutex_slots import (
    ExperimentDemand,
    ShelfMutexSlotsService,
    TargetingRule,
    VariantWeight,
)


class TestReaderFnvAssigner(unittest.TestCase):
    """Determinism, dispersion, rule override, and cache-invalidation tests for FNV assigner."""

    def _build_snapshot(self, ratio: float = 1.0, rules: tuple[TargetingRule, ...] = ()):
        slots_svc = ShelfMutexSlotsService()
        demands = [
            ExperimentDemand(
                experiment_id="exp_shelf_1",
                layer_id="shelf_home_rec_v1",
                traffic_ratio=ratio,
                variants=(
                    VariantWeight("ctrl", 0.5, is_control=True),
                    VariantWeight("treat", 0.5, is_control=False),
                ),
            )
        ]
        return slots_svc, slots_svc.allocate_layer("shelf_home_rec_v1", demands, rules=rules, total_slots=10000)

    def test_fnv1a_64_known_reference_vector(self) -> None:
        """64-bit FNV-1a matches standard reference digest for empty and ASCII strings."""
        self.assertEqual(fnv1a_64(""), 14695981039346656037)
        self.assertEqual(fnv1a_64("foobar"), 0x85944171F73967E8)

    def test_deterministic_assignment_and_cache_hit(self) -> None:
        """Same reader + snapshot produces identical slot & variant across repeated calls."""
        _, snap = self._build_snapshot()
        assigner = ReaderFnvAssignerService()
        req = ReaderAssignmentRequest("reader_0001", "shelf_home_rec_v1")
        d1 = assigner.assign_reader(req, snap)
        d2 = assigner.assign_reader(req, snap)
        self.assertFalse(d1.cache_hit)
        self.assertTrue(d2.cache_hit)
        self.assertEqual(d1.slot_index, d2.slot_index)
        self.assertEqual(d1.variant_id, d2.variant_id)

    def test_empty_reader_id_rejected(self) -> None:
        """Blank or whitespace reader_id raises ERR_EMPTY_READER_ID."""
        _, snap = self._build_snapshot()
        assigner = ReaderFnvAssignerService()
        with self.assertRaises(ReaderAssignerError) as ctx:
            assigner.assign_reader(ReaderAssignmentRequest("   ", "shelf_home_rec_v1"), snap)
        self.assertEqual(ctx.exception.code, ERR_EMPTY_READER_ID)

    def test_unallocated_slots_return_control_unallocated(self) -> None:
        """Readers landing outside allocated [0, 2000) slots get REASON_UNALLOCATED_SLOT."""
        _, snap = self._build_snapshot(ratio=0.2)
        assigner = ReaderFnvAssignerService()
        reqs = [ReaderAssignmentRequest(f"r_{i}", "shelf_home_rec_v1") for i in range(200)]
        decisions, report = assigner.assign_batch(reqs, snap)
        self.assertGreater(report.unallocated_count, 100)
        unalloc = [d for d in decisions if d.routing_reason == REASON_UNALLOCATED_SLOT]
        self.assertTrue(all(d.experiment_id is None and d.is_control for d in unalloc))

    def test_rule_override_and_tripped_breaker_precedence(self) -> None:
        """ & Rule override forces variant until breaker trips to control."""
        rule = TargetingRule(
            rule_id="r_vip",
            layer_id="shelf_home_rec_v1",
            audience_segment="academic",
            experiment_id="exp_shelf_1",
            priority_score=100,
            rule_type="curation_whitelist",
            action="force_variant",
            target_variant_id="treat",
        )
        slots_svc, snap_v1 = self._build_snapshot(rules=(rule,))
        assigner = ReaderFnvAssignerService()
        req = ReaderAssignmentRequest("academic_u1", "shelf_home_rec_v1", audience_segment="academic")

        d_before = assigner.assign_reader(req, snap_v1)
        self.assertEqual(d_before.routing_reason, REASON_RULE_OVERRIDE)
        self.assertEqual(d_before.variant_id, "treat")

        # Trip experiment to control -> assigner cache must invalidate and override to control.
        snap_v2 = slots_svc.apply_breaker_trip("shelf_home_rec_v1", {"exp_shelf_1"}, new_catalog_version=2)
        d_after = assigner.assign_reader(req, snap_v2)
        self.assertFalse(d_after.cache_hit)
        self.assertGreaterEqual(assigner.cache_invalidations, 1)
        self.assertEqual(d_after.routing_reason, REASON_BREAKER_TRIPPED_TO_CONTROL)
        self.assertEqual(d_after.variant_id, "ctrl")
        self.assertTrue(d_after.is_control)

    def test_stale_required_key_rejected(self) -> None:
        """Passing an outdated CacheInvalidationKey raises ERR_STALE_ASSIGNER_CACHE."""
        slots_svc, snap_v1 = self._build_snapshot()
        snap_v2 = slots_svc.apply_breaker_trip("shelf_home_rec_v1", {"exp_shelf_1"}, new_catalog_version=2)
        assigner = ReaderFnvAssignerService()
        stale_key = CacheInvalidationKey(snap_v1.catalog_version, snap_v1.config_hash)
        with self.assertRaises(ReaderAssignerError) as ctx:
            assigner.assign_reader(
                ReaderAssignmentRequest("r_1", "shelf_home_rec_v1"),
                snap_v2,
                require_active_key=stale_key,
            )
        self.assertEqual(ctx.exception.code, ERR_STALE_ASSIGNER_CACHE)

    def test_batch_dispersion_nearly_balanced(self) -> None:
        """50/50 split over 1000 readers assigns roughly 50% to ctrl and 50% to treat."""
        _, snap = self._build_snapshot(ratio=1.0)
        assigner = ReaderFnvAssignerService()
        reqs = [ReaderAssignmentRequest(f"lib_user_{i}", "shelf_home_rec_v1") for i in range(1000)]
        decisions, report = assigner.assign_batch(reqs, snap)
        self.assertEqual(report.total_readers, 1000)
        self.assertTrue(all(d.routing_reason == REASON_MUTEX_SLOT_MATCH for d in decisions))
        ctrl_n = report.variant_counts["exp_shelf_1:ctrl"]
        treat_n = report.variant_counts["exp_shelf_1:treat"]
        self.assertEqual(ctrl_n + treat_n, 1000)
        self.assertTrue(430 <= ctrl_n <= 570)


if __name__ == "__main__":
    unittest.main()
