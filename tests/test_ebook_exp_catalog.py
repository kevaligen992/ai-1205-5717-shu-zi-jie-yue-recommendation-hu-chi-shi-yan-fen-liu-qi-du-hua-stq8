"""Independent contract and TRAP tests for ebook_exp_catalog."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from ebook_ab_breaker.ebook_exp_catalog import (
    ERR_CATALOG_LAYER_MISSING,
    ERR_INVALIDATION_DAG_CYCLE,
    ERR_STALE_CATALOG_VERSION,
    CatalogError,
    EbookExpCatalogService,
)
from ebook_ab_breaker.ebook_exp_catalog.catalog_wal import validate_invalidation_dag
from ebook_ab_breaker.shelf_mutex_slots import (
    ExperimentDemand,
    ShelfMutexSlotsService,
    VariantWeight,
)


class TestEbookExpCatalog(unittest.TestCase):
    """Tests for SQLite WAL catalog versioning, optimistic locking, DAG validation, and ro fallback."""

    def _sample_snapshot(self, version: int = 1, tripped: bool = False):
        slots = ShelfMutexSlotsService()
        demands = [
            ExperimentDemand(
                experiment_id="exp_catalog_a",
                layer_id="shelf_home_rec_v1",
                traffic_ratio=1.0,
                variants=(
                    VariantWeight("ctrl", 0.5, is_control=True),
                    VariantWeight("treat", 0.5, is_control=False),
                ),
                is_tripped_to_control=tripped,
            )
        ]
        return slots.allocate_layer("shelf_home_rec_v1", demands, total_slots=1000, catalog_version=version)

    def test_publish_and_roundtrip_snapshot_wal(self) -> None:
        """Committed snapshot persists in SQLite WAL and deserializes identically."""
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EbookExpCatalogService(Path(tmpdir) / "catalog.db")
            try:
                snap = self._sample_snapshot(version=1)
                rec, evt = svc.publish_snapshot(snap, reason="init", expected_prior_version=0)
                self.assertEqual(rec.catalog_version, 1)
                self.assertEqual(evt.new_version, 1)
                fetched = svc.get_active_snapshot("shelf_home_rec_v1")
                self.assertEqual(fetched.config_hash, snap.config_hash)
                self.assertEqual(fetched.conserved_slot_sum, 1000)
                self.assertEqual(len(fetched.intervals), 1)
            finally:
                svc.close()

    def test_stale_optimistic_version_rejected(self) -> None:
        """Publishing with stale expected_prior_version raises ERR_STALE_CATALOG_VERSION."""
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EbookExpCatalogService(Path(tmpdir) / "catalog.db")
            try:
                s1 = self._sample_snapshot(version=1)
                svc.publish_snapshot(s1, reason="v1", expected_prior_version=0)
                s2 = self._sample_snapshot(version=2, tripped=True)
                svc.publish_snapshot(s2, reason="v2", expected_prior_version=1)

                s_stale = self._sample_snapshot(version=3)
                with self.assertRaises(CatalogError) as ctx:
                    svc.publish_snapshot(s_stale, reason="stale", expected_prior_version=1)
                self.assertEqual(ctx.exception.code, ERR_STALE_CATALOG_VERSION)
            finally:
                svc.close()

    def test_non_monotonic_version_rejected(self) -> None:
        """Decreasing or duplicate catalog_version is rejected by WAL commit guard."""
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EbookExpCatalogService(Path(tmpdir) / "catalog.db")
            try:
                s1 = self._sample_snapshot(version=2)
                svc.publish_snapshot(s1, reason="v2", expected_prior_version=0)
                with self.assertRaises(CatalogError) as ctx:
                    svc.publish_snapshot(self._sample_snapshot(version=2), reason="dup")
                self.assertEqual(ctx.exception.code, ERR_STALE_CATALOG_VERSION)
            finally:
                svc.close()

    def test_invalidation_dag_cycle_detected(self) -> None:
        """Cyclic cache-invalidation dependency graph raises ERR_INVALIDATION_DAG_CYCLE."""
        cyclic = {
            "shelf_mutex_slots": ("reader_fnv_assigner",),
            "reader_fnv_assigner": ("dropout_burn_monitor",),
            "dropout_burn_monitor": ("shelf_mutex_slots",),
        }
        with self.assertRaises(CatalogError) as ctx:
            validate_invalidation_dag(cyclic)
        self.assertEqual(ctx.exception.code, ERR_INVALIDATION_DAG_CYCLE)

    def test_missing_layer_raises_error(self) -> None:
        """Querying uncommitted layer raises ERR_CATALOG_LAYER_MISSING."""
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EbookExpCatalogService(Path(tmpdir) / "catalog.db")
            try:
                with self.assertRaises(CatalogError) as ctx:
                    svc.get_active_snapshot("nonexistent_layer")
                self.assertEqual(ctx.exception.code, ERR_CATALOG_LAYER_MISSING)
            finally:
                svc.close()

    def test_version_history_ordered_and_key_updates(self) -> None:
        """Version history preserves ascending order and active_key reflects latest tripped hash."""
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EbookExpCatalogService(Path(tmpdir) / "catalog.db")
            try:
                s1 = self._sample_snapshot(version=1, tripped=False)
                s2 = self._sample_snapshot(version=2, tripped=True)
                svc.publish_snapshot(s1, reason="init")
                svc.publish_snapshot(s2, reason="trip")
                history = svc.list_versions("shelf_home_rec_v1")
                self.assertEqual([h.catalog_version for h in history], [1, 2])
                self.assertEqual(history[1].tripped_experiments, ("exp_catalog_a",))
                key = svc.get_active_key("shelf_home_rec_v1")
                self.assertEqual(key.catalog_version, 2)
                self.assertEqual(key.config_hash, s2.config_hash)
            finally:
                svc.close()


if __name__ == "__main__":
    unittest.main()
