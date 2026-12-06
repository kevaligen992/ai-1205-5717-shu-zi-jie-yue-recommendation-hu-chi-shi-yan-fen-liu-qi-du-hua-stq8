"""SQLite WAL audit ledger, hash-chain verification, and atomic JSON export."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ebook_ab_breaker.core.ebook_wal import (
    TransactionWalGuard,
    atomic_write_json,
    canonical_config_hash,
    open_wal_connection,
    utc_now_iso,
)
from ebook_ab_breaker.dropoff_trip_switch.contracts import TripVoucher
from ebook_ab_breaker.shelf_mutex_slots.contracts import SlotAllocationSnapshot

from .contracts import (
    AuditChainVerification,
    AuditSlotSnapshotRecord,
    AuditTripVoucherRecord,
)

GENESIS_DIGEST = "0" * 64


class AbAuditWalStore:
    """SQLite WAL store for active slot snapshots and circuit-breaker trip vouchers."""

    def __init__(self, db_path: str | Path) -> None:
        self._conn, self.resolved_db_path = open_wal_connection(db_path)
        self._init_schema()

    def _init_schema(self) -> None:
        with TransactionWalGuard(self._conn):
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS audit_slot_snapshots (
                    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    layer_id TEXT NOT NULL,
                    catalog_version INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    total_slots INTEGER NOT NULL,
                    conserved_slot_sum INTEGER NOT NULL,
                    interval_count INTEGER NOT NULL,
                    conflict_count INTEGER NOT NULL,
                    tripped_json TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    previous_digest TEXT NOT NULL,
                    entry_digest TEXT NOT NULL,
                    recorded_at_utc TEXT NOT NULL
                );
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS audit_trip_vouchers (
                    seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    voucher_id TEXT NOT NULL UNIQUE,
                    experiment_id TEXT NOT NULL,
                    layer_id TEXT NOT NULL,
                    control_variant_id TEXT NOT NULL,
                    trip_reason TEXT NOT NULL,
                    cuped_lift REAL NOT NULL,
                    z_score REAL NOT NULL,
                    srm_p_value REAL,
                    previous_catalog_version INTEGER NOT NULL,
                    effective_catalog_version INTEGER NOT NULL,
                    effective_config_hash TEXT NOT NULL,
                    invalidated_modules_json TEXT NOT NULL,
                    issued_at_utc TEXT NOT NULL,
                    previous_digest TEXT NOT NULL,
                    entry_digest TEXT NOT NULL
                );
                """
            )

    def _last_snapshot_digest(self) -> str:
        row = self._conn.execute(
            "SELECT entry_digest FROM audit_slot_snapshots ORDER BY audit_id DESC LIMIT 1"
        ).fetchone()
        return str(row["entry_digest"]) if row is not None else GENESIS_DIGEST

    def _last_voucher_digest(self) -> str:
        row = self._conn.execute(
            "SELECT entry_digest FROM audit_trip_vouchers ORDER BY seq_id DESC LIMIT 1"
        ).fetchone()
        return str(row["entry_digest"]) if row is not None else GENESIS_DIGEST

    def append_slot_snapshot(self, snapshot: SlotAllocationSnapshot) -> AuditSlotSnapshotRecord:
        """Append a zero-overlap slot snapshot to the hash-chained audit table."""
        recorded_at = utc_now_iso()
        tripped = tuple(sorted(iv.experiment_id for iv in snapshot.intervals if iv.is_tripped_to_control))
        payload = {
            "layer_id": snapshot.layer_id,
            "catalog_version": snapshot.catalog_version,
            "config_hash": snapshot.config_hash,
            "total_slots": snapshot.total_slots,
            "conserved_slot_sum": snapshot.conserved_slot_sum,
            "intervals": [
                {
                    "experiment_id": iv.experiment_id,
                    "slot_start": iv.slot_start,
                    "slot_end": iv.slot_end,
                    "is_tripped_to_control": iv.is_tripped_to_control,
                }
                for iv in snapshot.intervals
            ],
            "conflict_count": len(snapshot.rule_conflicts),
        }
        payload_json = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        tripped_json = json.dumps(list(tripped))

        with TransactionWalGuard(self._conn):
            prev_digest = self._last_snapshot_digest()
            entry_digest = canonical_config_hash(
                {
                    "previous_digest": prev_digest,
                    "payload": payload,
                    "recorded_at_utc": recorded_at,
                }
            )
            cursor = self._conn.execute(
                """
                INSERT INTO audit_slot_snapshots (
                    layer_id, catalog_version, config_hash, total_slots, conserved_slot_sum,
                    interval_count, conflict_count, tripped_json, payload_json,
                    previous_digest, entry_digest, recorded_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    snapshot.layer_id,
                    snapshot.catalog_version,
                    snapshot.config_hash,
                    snapshot.total_slots,
                    snapshot.conserved_slot_sum,
                    len(snapshot.intervals),
                    len(snapshot.rule_conflicts),
                    tripped_json,
                    payload_json,
                    prev_digest,
                    entry_digest,
                    recorded_at,
                ),
            )
            audit_id = int(cursor.lastrowid)

        return AuditSlotSnapshotRecord(
            audit_id=audit_id,
            layer_id=snapshot.layer_id,
            catalog_version=snapshot.catalog_version,
            config_hash=snapshot.config_hash,
            total_slots=snapshot.total_slots,
            conserved_slot_sum=snapshot.conserved_slot_sum,
            interval_count=len(snapshot.intervals),
            conflict_count=len(snapshot.rule_conflicts),
            tripped_experiments=tripped,
            previous_digest=prev_digest,
            entry_digest=entry_digest,
            recorded_at_utc=recorded_at,
        )

    def append_trip_voucher(self, voucher: TripVoucher) -> AuditTripVoucherRecord:
        """Append an idempotent trip voucher to the audit ledger."""
        with TransactionWalGuard(self._conn):
            existing = self._conn.execute(
                "SELECT * FROM audit_trip_vouchers WHERE voucher_id = ?",
                (voucher.voucher_id,),
            ).fetchone()
            if existing is not None:
                return self._row_to_voucher(existing)

            prev_digest = self._last_voucher_digest()
            payload_for_hash: dict[str, Any] = {
                "previous_digest": prev_digest,
                "voucher_id": voucher.voucher_id,
                "experiment_id": voucher.experiment_id,
                "layer_id": voucher.layer_id,
                "trip_reason": voucher.trip_reason,
                "effective_catalog_version": voucher.effective_catalog_version,
                "effective_config_hash": voucher.effective_config_hash,
            }
            entry_digest = canonical_config_hash(payload_for_hash)
            mods_json = json.dumps(list(voucher.invalidated_modules))
            self._conn.execute(
                """
                INSERT INTO audit_trip_vouchers (
                    voucher_id, experiment_id, layer_id, control_variant_id, trip_reason,
                    cuped_lift, z_score, srm_p_value, previous_catalog_version,
                    effective_catalog_version, effective_config_hash,
                    invalidated_modules_json, issued_at_utc, previous_digest, entry_digest
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    voucher.voucher_id,
                    voucher.experiment_id,
                    voucher.layer_id,
                    voucher.control_variant_id,
                    voucher.trip_reason,
                    voucher.cuped_lift,
                    voucher.z_score,
                    voucher.srm_p_value,
                    voucher.previous_catalog_version,
                    voucher.effective_catalog_version,
                    voucher.effective_config_hash,
                    mods_json,
                    voucher.issued_at_utc,
                    prev_digest,
                    entry_digest,
                ),
            )

        return AuditTripVoucherRecord(
            voucher_id=voucher.voucher_id,
            experiment_id=voucher.experiment_id,
            layer_id=voucher.layer_id,
            control_variant_id=voucher.control_variant_id,
            trip_reason=voucher.trip_reason,
            cuped_lift=voucher.cuped_lift,
            z_score=voucher.z_score,
            srm_p_value=voucher.srm_p_value,
            previous_catalog_version=voucher.previous_catalog_version,
            effective_catalog_version=voucher.effective_catalog_version,
            effective_config_hash=voucher.effective_config_hash,
            invalidated_modules=voucher.invalidated_modules,
            issued_at_utc=voucher.issued_at_utc,
            entry_digest=entry_digest,
        )

    def _row_to_voucher(self, row: Any) -> AuditTripVoucherRecord:
        return AuditTripVoucherRecord(
            voucher_id=str(row["voucher_id"]),
            experiment_id=str(row["experiment_id"]),
            layer_id=str(row["layer_id"]),
            control_variant_id=str(row["control_variant_id"]),
            trip_reason=str(row["trip_reason"]),
            cuped_lift=float(row["cuped_lift"]),
            z_score=float(row["z_score"]),
            srm_p_value=float(row["srm_p_value"]) if row["srm_p_value"] is not None else None,
            previous_catalog_version=int(row["previous_catalog_version"]),
            effective_catalog_version=int(row["effective_catalog_version"]),
            effective_config_hash=str(row["effective_config_hash"]),
            invalidated_modules=tuple(json.loads(str(row["invalidated_modules_json"]))),
            issued_at_utc=str(row["issued_at_utc"]),
            entry_digest=str(row["entry_digest"]),
        )

    def list_snapshots(self) -> tuple[AuditSlotSnapshotRecord, ...]:
        rows = self._conn.execute("SELECT * FROM audit_slot_snapshots ORDER BY audit_id ASC").fetchall()
        return tuple(
            AuditSlotSnapshotRecord(
                audit_id=int(r["audit_id"]),
                layer_id=str(r["layer_id"]),
                catalog_version=int(r["catalog_version"]),
                config_hash=str(r["config_hash"]),
                total_slots=int(r["total_slots"]),
                conserved_slot_sum=int(r["conserved_slot_sum"]),
                interval_count=int(r["interval_count"]),
                conflict_count=int(r["conflict_count"]),
                tripped_experiments=tuple(json.loads(str(r["tripped_json"]))),
                previous_digest=str(r["previous_digest"]),
                entry_digest=str(r["entry_digest"]),
                recorded_at_utc=str(r["recorded_at_utc"]),
            )
            for r in rows
        )

    def list_vouchers(self) -> tuple[AuditTripVoucherRecord, ...]:
        rows = self._conn.execute("SELECT * FROM audit_trip_vouchers ORDER BY seq_id ASC").fetchall()
        return tuple(self._row_to_voucher(r) for r in rows)

    def verify_chains(self) -> AuditChainVerification:
        """Verify SHA-256 hash chain continuity for snapshots and trip vouchers."""
        snap_rows = self._conn.execute("SELECT * FROM audit_slot_snapshots ORDER BY audit_id ASC").fetchall()
        expected_prev = GENESIS_DIGEST
        for row in snap_rows:
            if str(row["previous_digest"]) != expected_prev:
                return AuditChainVerification(
                    valid=False,
                    snapshot_entries_checked=int(row["audit_id"]),
                    voucher_entries_checked=0,
                    broken_at_id=f"snapshot:{row['audit_id']}",
                    reason="previous_digest mismatch",
                )
            recomputed = canonical_config_hash(
                {
                    "previous_digest": expected_prev,
                    "payload": json.loads(str(row["payload_json"])),
                    "recorded_at_utc": str(row["recorded_at_utc"]),
                }
            )
            if recomputed != str(row["entry_digest"]):
                return AuditChainVerification(
                    valid=False,
                    snapshot_entries_checked=int(row["audit_id"]),
                    voucher_entries_checked=0,
                    broken_at_id=f"snapshot:{row['audit_id']}",
                    reason="entry_digest tampered",
                )
            expected_prev = recomputed

        voucher_rows = self._conn.execute("SELECT * FROM audit_trip_vouchers ORDER BY seq_id ASC").fetchall()
        expected_v_prev = GENESIS_DIGEST
        for row in voucher_rows:
            if str(row["previous_digest"]) != expected_v_prev:
                return AuditChainVerification(
                    valid=False,
                    snapshot_entries_checked=len(snap_rows),
                    voucher_entries_checked=int(row["seq_id"]),
                    broken_at_id=f"voucher:{row['voucher_id']}",
                    reason="voucher previous_digest mismatch",
                )
            recomputed_v = canonical_config_hash(
                {
                    "previous_digest": expected_v_prev,
                    "voucher_id": str(row["voucher_id"]),
                    "experiment_id": str(row["experiment_id"]),
                    "layer_id": str(row["layer_id"]),
                    "trip_reason": str(row["trip_reason"]),
                    "effective_catalog_version": int(row["effective_catalog_version"]),
                    "effective_config_hash": str(row["effective_config_hash"]),
                }
            )
            if recomputed_v != str(row["entry_digest"]):
                return AuditChainVerification(
                    valid=False,
                    snapshot_entries_checked=len(snap_rows),
                    voucher_entries_checked=int(row["seq_id"]),
                    broken_at_id=f"voucher:{row['voucher_id']}",
                    reason="voucher entry_digest tampered",
                )
            expected_v_prev = recomputed_v

        return AuditChainVerification(
            valid=True,
            snapshot_entries_checked=len(snap_rows),
            voucher_entries_checked=len(voucher_rows),
        )

    def export_manifest(self, output_dir: str | Path) -> Path:
        """Atomically export active audit snapshots and vouchers to JSON."""
        target = Path(output_dir) / "ebook_ab_audit_manifest.json"
        snapshots = [
            {
                "audit_id": s.audit_id,
                "layer_id": s.layer_id,
                "catalog_version": s.catalog_version,
                "config_hash": s.config_hash,
                "conserved_slot_sum": s.conserved_slot_sum,
                "tripped_experiments": list(s.tripped_experiments),
                "entry_digest": s.entry_digest,
            }
            for s in self.list_snapshots()
        ]
        vouchers = [
            {
                "voucher_id": v.voucher_id,
                "experiment_id": v.experiment_id,
                "trip_reason": v.trip_reason,
                "cuped_lift": v.cuped_lift,
                "z_score": v.z_score,
                "effective_catalog_version": v.effective_catalog_version,
                "effective_config_hash": v.effective_config_hash,
                "invalidated_modules": list(v.invalidated_modules),
                "entry_digest": v.entry_digest,
            }
            for v in self.list_vouchers()
        ]
        return atomic_write_json(
            target,
            {
                "snapshots": snapshots,
                "vouchers": vouchers,
                "chain_verification": self.verify_chains(),
            },
        )

    def close(self) -> None:
        self._conn.close()
