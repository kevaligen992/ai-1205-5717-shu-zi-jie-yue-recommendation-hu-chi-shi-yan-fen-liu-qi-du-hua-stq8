"""Independent contract and integrity tests for ebook_ab_audit."""

from __future__ import annotations

import os
import sqlite3
import tempfile
import unittest
from pathlib import Path

from ebook_ab_breaker.core.ebook_wal import read_json_safe, resolve_writable_dir
from ebook_ab_breaker.dropoff_trip_switch import TRIP_REASON_SEVERE_DROPOUT_LIFT, TripVoucher
from ebook_ab_breaker.ebook_ab_audit import EbookAbAuditService
from ebook_ab_breaker.shelf_mutex_slots import (
    ExperimentDemand,
    ShelfMutexSlotsService,
    VariantWeight,
)


class TestEbookAbAudit(unittest.TestCase):
    """Tests for snapshot & voucher WAL logging, hash-chain verification, and read-only fallback."""

    def _make_snapshot(self, version: int = 1, tripped: bool = False):
        svc = ShelfMutexSlotsService()
        demands = [
            ExperimentDemand(
                "exp_audit",
                "layer1",
                1.0,
                (VariantWeight("ctrl", 0.5, True), VariantWeight("treat", 0.5, False)),
                is_tripped_to_control=tripped,
            )
        ]
        return svc.allocate_layer("layer1", demands, total_slots=1000, catalog_version=version)

    def _make_voucher(self, voucher_id: str = "VOUCH-AABBCC112233") -> TripVoucher:
        return TripVoucher(
            voucher_id=voucher_id,
            experiment_id="exp_audit",
            layer_id="layer1",
            control_variant_id="ctrl",
            trip_reason=TRIP_REASON_SEVERE_DROPOUT_LIFT,
            cuped_lift=0.16,
            z_score=4.5,
            srm_p_value=0.42,
            previous_catalog_version=1,
            previous_config_hash="prev_h",
            effective_catalog_version=2,
            effective_config_hash="next_h",
            invalidated_modules=("shelf_mutex_slots", "reader_fnv_assigner", "dropout_burn_monitor"),
            issued_at_utc="2026-12-05T12:00:00Z",
        )

    def test_append_snapshots_and_verify_hash_chain(self) -> None:
        """Hash-chained snapshot ledger verifies valid across multiple versions."""
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EbookAbAuditService(Path(tmpdir) / "audit.db")
            try:
                r1 = svc.record_snapshot(self._make_snapshot(version=1, tripped=False))
                r2 = svc.record_snapshot(self._make_snapshot(version=2, tripped=True))
                self.assertEqual(r2.previous_digest, r1.entry_digest)
                check = svc.verify_integrity()
                self.assertTrue(check.valid)
                self.assertEqual(check.snapshot_entries_checked, 2)
            finally:
                svc.close()

    def test_voucher_idempotent_append(self) -> None:
        """Appending the same voucher_id twice does not duplicate rows or break hash chain."""
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EbookAbAuditService(Path(tmpdir) / "audit.db")
            try:
                v = self._make_voucher()
                rec1 = svc.record_trip_voucher(v)
                rec2 = svc.record_trip_voucher(v)
                self.assertEqual(rec1.entry_digest, rec2.entry_digest)
                self.assertEqual(len(svc.list_vouchers()), 1)
                self.assertTrue(svc.verify_integrity().valid)
            finally:
                svc.close()

    def test_tampered_audit_row_detected(self) -> None:
        """Modifying persisted payload directly in SQLite causes verify_integrity() to fail."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "audit.db"
            svc = EbookAbAuditService(db_path)
            svc.record_snapshot(self._make_snapshot(version=1))
            svc.close()

            conn = sqlite3.connect(str(db_path))
            conn.execute("UPDATE audit_slot_snapshots SET payload_json = '{\"tampered\":true}' WHERE audit_id = 1")
            conn.commit()
            conn.close()

            svc2 = EbookAbAuditService(db_path)
            try:
                check = svc2.verify_integrity()
                self.assertFalse(check.valid)
                self.assertEqual(check.broken_at_id, "snapshot:1")
            finally:
                svc2.close()

    def test_export_manifest_atomic_json(self) -> None:
        """export_manifest writes valid JSON containing snapshots, vouchers, and chain status."""
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EbookAbAuditService(Path(tmpdir) / "audit.db")
            try:
                svc.record_snapshot(self._make_snapshot(version=1))
                svc.record_trip_voucher(self._make_voucher())
                manifest_path = svc.export_manifest(tmpdir)
                data = read_json_safe(manifest_path)
                self.assertEqual(len(data["snapshots"]), 1)
                self.assertEqual(len(data["vouchers"]), 1)
                self.assertTrue(data["chain_verification"]["valid"])
            finally:
                svc.close()

    def test_read_only_directory_falls_back_to_writable_tempdir(self) -> None:
        """When preferred directory is read-only (0555), WAL store transparently falls back to tempdir."""
        with tempfile.TemporaryDirectory() as tmpdir:
            ro_dir = Path(tmpdir) / "ro_mount"
            ro_dir.mkdir()
            os.chmod(ro_dir, 0o555)
            prev_env = os.environ.get("EBOOK_AB_STATE_DIR")
            os.environ["EBOOK_AB_STATE_DIR"] = str(Path(tmpdir) / "fallback_state")
            try:
                resolved = resolve_writable_dir(ro_dir)
                if os.geteuid() != 0:
                    self.assertNotEqual(resolved, ro_dir)
                svc = EbookAbAuditService(ro_dir / "audit.db")
                try:
                    svc.record_snapshot(self._make_snapshot(version=1))
                    self.assertEqual(len(svc.list_snapshots()), 1)
                finally:
                    svc.close()
            finally:
                if prev_env is None:
                    os.environ.pop("EBOOK_AB_STATE_DIR", None)
                else:
                    os.environ["EBOOK_AB_STATE_DIR"] = prev_env
                os.chmod(ro_dir, 0o755)

    def test_multiple_vouchers_chain_linked(self) -> None:
        """Sequential distinct vouchers form a valid SHA-256 chain."""
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EbookAbAuditService(Path(tmpdir) / "audit.db")
            try:
                svc.record_trip_voucher(self._make_voucher("VOUCH-0001"))
                svc.record_trip_voucher(self._make_voucher("VOUCH-0002"))
                check = svc.verify_integrity()
                self.assertTrue(check.valid)
                self.assertEqual(check.voucher_entries_checked, 2)
            finally:
                svc.close()


if __name__ == "__main__":
    unittest.main()
