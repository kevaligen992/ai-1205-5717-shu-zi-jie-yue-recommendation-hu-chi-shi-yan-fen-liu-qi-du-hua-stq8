"""Public service facade for recording and verifying AB breaker audit logs."""

from __future__ import annotations

from pathlib import Path

from ebook_ab_breaker.dropoff_trip_switch.contracts import TripVoucher
from ebook_ab_breaker.shelf_mutex_slots.contracts import SlotAllocationSnapshot

from .ab_audit_store import AbAuditWalStore
from .contracts import (
    AuditChainVerification,
    AuditSlotSnapshotRecord,
    AuditTripVoucherRecord,
)


class EbookAbAuditService:
    """Records immutable slot snapshots, trip vouchers, and verifies chain integrity."""

    def __init__(self, db_path: str | Path) -> None:
        self._store = AbAuditWalStore(db_path)

    @property
    def resolved_db_path(self) -> Path:
        return self._store.resolved_db_path

    def record_snapshot(self, snapshot: SlotAllocationSnapshot) -> AuditSlotSnapshotRecord:
        return self._store.append_slot_snapshot(snapshot)

    def record_trip_voucher(self, voucher: TripVoucher) -> AuditTripVoucherRecord:
        return self._store.append_trip_voucher(voucher)

    def list_snapshots(self) -> tuple[AuditSlotSnapshotRecord, ...]:
        return self._store.list_snapshots()

    def list_vouchers(self) -> tuple[AuditTripVoucherRecord, ...]:
        return self._store.list_vouchers()

    def verify_integrity(self) -> AuditChainVerification:
        return self._store.verify_chains()

    def export_manifest(self, output_dir: str | Path) -> Path:
        return self._store.export_manifest(output_dir)

    def close(self) -> None:
        self._store.close()
