"""Durable SQLite WAL ledger for backfill dedup, pending slow reads, and decisions.

The dedup table has a PRIMARY KEY on the stable borrow/report key and uses
``INSERT OR IGNORE`` plus an incrementing ``duplicate_count``, so retries of the
same borrow are counted exactly once *within the process and after restart*: the
accepted payload is persisted and reconstructed on the next run.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from pathlib import Path
from typing import Any, Sequence

from ebook_ab_breaker.core.ebook_wal import (
    TransactionWalGuard,
    _to_json_ready,
    open_wal_connection,
    utc_now_iso,
)

from .contracts import BackfillReport, PendingBorrow


def serialize_report(report: BackfillReport) -> str:
    return json.dumps(_to_json_ready(report), ensure_ascii=False, sort_keys=True)


def deserialize_report(raw: str) -> BackfillReport:
    from .parsing import report_from_dict

    return report_from_dict(json.loads(raw))


class BackfillReadbackLedger:
    """SQLite-backed idempotent backfill ledger and read-back decision log."""

    def __init__(self, db_path: str | Path) -> None:
        self._conn, self.resolved_db_path = open_wal_connection(db_path)
        self._lock = threading.RLock()
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, TransactionWalGuard(self._conn):
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS backfill_reports (
                    report_key TEXT PRIMARY KEY,
                    layer_id TEXT NOT NULL,
                    experiment_id TEXT NOT NULL,
                    variant_id TEXT NOT NULL,
                    borrow_id TEXT,
                    identity_fingerprint TEXT,
                    borrow_catalog_version INTEGER,
                    borrow_config_hash TEXT,
                    reported_at_ts INTEGER,
                    batch_id TEXT,
                    payload_json TEXT NOT NULL,
                    first_seen_at_utc TEXT NOT NULL,
                    duplicate_count INTEGER NOT NULL DEFAULT 0
                );
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_backfill_reports_exp
                    ON backfill_reports(layer_id, experiment_id, borrow_catalog_version);
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS backfill_batches (
                    batch_id TEXT PRIMARY KEY,
                    layer_id TEXT NOT NULL,
                    submitted_at_utc TEXT NOT NULL,
                    submitted_at_ts INTEGER,
                    report_total INTEGER NOT NULL,
                    accepted_count INTEGER NOT NULL,
                    duplicate_count INTEGER NOT NULL,
                    payload_json TEXT NOT NULL
                );
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pending_borrows (
                    pending_key TEXT NOT NULL,
                    layer_id TEXT NOT NULL,
                    experiment_id TEXT NOT NULL,
                    variant_id TEXT,
                    borrow_catalog_version INTEGER,
                    borrow_id TEXT,
                    identity_fingerprint TEXT,
                    registered_at_utc TEXT NOT NULL,
                    resolved_at_utc TEXT,
                    resolved_by_key TEXT,
                    PRIMARY KEY (pending_key, experiment_id)
                );
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS readback_decisions (
                    decision_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    decision_key TEXT NOT NULL UNIQUE,
                    layer_id TEXT NOT NULL,
                    experiment_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    reason_code TEXT NOT NULL,
                    breaker_state TEXT NOT NULL,
                    cooldown_remaining INTEGER NOT NULL,
                    pending_remaining INTEGER NOT NULL,
                    catalog_version INTEGER,
                    config_hash TEXT,
                    evaluation_digest TEXT,
                    detail_json TEXT NOT NULL,
                    decided_at_utc TEXT NOT NULL
                );
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS readback_routing_head (
                    layer_id TEXT NOT NULL,
                    experiment_id TEXT NOT NULL,
                    decision_id INTEGER NOT NULL,
                    action TEXT NOT NULL,
                    reason_code TEXT NOT NULL,
                    breaker_state TEXT NOT NULL,
                    routed_to_control INTEGER NOT NULL,
                    catalog_version INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    evaluation_digest TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (layer_id, experiment_id)
                );
                """
            )

    # ------------------------------------------------------------------ ingest
    def ingest_batch(
        self,
        *,
        batch_id: str,
        layer_id: str,
        reports: Sequence[tuple[BackfillReport, str]],
        submitted_at_ts: int | None,
        batch_payload: dict[str, Any] | None = None,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """Persist a batch with dedup.

        Returns ``(accepted_keys, duplicate_keys)``.  A repeated key is never
        overwritten and never counted again; its duplicate counter advances.
        """
        now_utc = utc_now_iso()
        accepted: list[str] = []
        duplicates: list[str] = []
        with self._lock, TransactionWalGuard(self._conn):
            for report, key in reports:
                outcome = report.outcome
                fingerprint = key if key.startswith("fp:") else None
                cursor = self._conn.execute(
                    """
                    INSERT OR IGNORE INTO backfill_reports (
                        report_key, layer_id, experiment_id, variant_id, borrow_id,
                        identity_fingerprint, borrow_catalog_version, borrow_config_hash,
                        reported_at_ts, batch_id, payload_json, first_seen_at_utc,
                        duplicate_count
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                    """,
                    (
                        key,
                        layer_id,
                        outcome.experiment_id,
                        outcome.variant_id,
                        report.borrow_id or outcome.borrow_id,
                        fingerprint,
                        report.effective_borrow_version(),
                        report.effective_borrow_hash(),
                        report.reported_at_ts or outcome.report_ts,
                        batch_id,
                        serialize_report(report),
                        now_utc,
                    ),
                )
                if int(cursor.rowcount) == 1:
                    accepted.append(key)
                else:
                    duplicates.append(key)
                    self._conn.execute(
                        "UPDATE backfill_reports SET duplicate_count = duplicate_count + 1 WHERE report_key = ?",
                        (key,),
                    )

            self._conn.execute(
                """
                INSERT INTO backfill_batches (
                    batch_id, layer_id, submitted_at_utc, submitted_at_ts,
                    report_total, accepted_count, duplicate_count, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(batch_id) DO UPDATE SET
                    report_total = backfill_batches.report_total + excluded.report_total,
                    accepted_count = backfill_batches.accepted_count + excluded.accepted_count,
                    duplicate_count = backfill_batches.duplicate_count + excluded.duplicate_count,
                    payload_json = excluded.payload_json
                """,
                (
                    batch_id,
                    layer_id,
                    now_utc,
                    submitted_at_ts,
                    len(reports),
                    len(accepted),
                    len(duplicates),
                    json.dumps(batch_payload or {"batch_id": batch_id}, ensure_ascii=False, sort_keys=True),
                ),
            )
        return tuple(accepted), tuple(duplicates)

    # ----------------------------------------------------------------- pending
    def upsert_pending(self, layer_id: str, pending: PendingBorrow) -> None:
        now_utc = utc_now_iso()
        with self._lock, TransactionWalGuard(self._conn):
            self._conn.execute(
                """
                INSERT OR IGNORE INTO pending_borrows (
                    pending_key, layer_id, experiment_id, variant_id,
                    borrow_catalog_version, borrow_id, registered_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    pending.pending_key,
                    layer_id,
                    pending.experiment_id,
                    pending.variant_id,
                    pending.borrow_catalog_version,
                    pending.borrow_id,
                    now_utc,
                ),
            )

    def resolve_pending_for_report(
        self, layer_id: str, report: BackfillReport, report_key: str
    ) -> tuple[str, ...]:
        """Mark pending slow-read borrows resolved when a matching report lands."""
        candidates = {report_key}
        bid = report.borrow_id or report.outcome.borrow_id
        if bid:
            candidates.add(f"borrow:{bid}")
            candidates.add(bid)
        if report_key.startswith("fp:"):
            candidates.add(report_key)

        resolved: list[str] = []
        now_utc = utc_now_iso()
        with self._lock, TransactionWalGuard(self._conn):
            rows = self._conn.execute(
                """
                SELECT pending_key, experiment_id, borrow_id, identity_fingerprint
                FROM pending_borrows
                WHERE layer_id = ? AND resolved_at_utc IS NULL
                """,
                (layer_id,),
            ).fetchall()
            for row in rows:
                pkey = str(row["pending_key"])
                row_borrow_id = row["borrow_id"]
                row_fp = row["identity_fingerprint"]
                matches = (
                    pkey in candidates
                    or f"pending:{pkey}" in candidates
                    or (row_borrow_id is not None and (f"borrow:{row_borrow_id}" in candidates or str(row_borrow_id) in candidates))
                    or (row_fp is not None and row_fp in candidates)
                )
                if matches:
                    self._conn.execute(
                        """
                        UPDATE pending_borrows
                        SET resolved_at_utc = ?, resolved_by_key = ?
                        WHERE pending_key = ? AND experiment_id = ? AND resolved_at_utc IS NULL
                        """,
                        (now_utc, report_key, pkey, str(row["experiment_id"])),
                    )
                    resolved.append(pkey)
        return tuple(resolved)

    def pending_counts(self, layer_id: str, experiment_id: str) -> tuple[int, int]:
        """Return ``(total_registered, still_unresolved)`` for one experiment."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN resolved_at_utc IS NULL THEN 1 ELSE 0 END) AS unresolved
                FROM pending_borrows
                WHERE layer_id = ? AND experiment_id = ?
                """,
                (layer_id, experiment_id),
            ).fetchone()
        total = int(row["total"] or 0) if row is not None else 0
        unresolved = int(row["unresolved"] or 0) if row is not None else 0
        return total, unresolved

    def count_unresolved_pending(self, layer_id: str, experiment_id: str | None = None) -> int:
        if experiment_id is not None:
            return self.pending_counts(layer_id, experiment_id)[1]
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM pending_borrows WHERE layer_id = ? AND resolved_at_utc IS NULL",
                (layer_id,),
            ).fetchone()
        return int(row["n"]) if row is not None else 0

    def list_unresolved_pending(self, layer_id: str, experiment_id: str | None = None) -> tuple[dict[str, Any], ...]:
        sql = "SELECT * FROM pending_borrows WHERE layer_id = ? AND resolved_at_utc IS NULL"
        params: list[Any] = [layer_id]
        if experiment_id is not None:
            sql += " AND experiment_id = ?"
            params.append(experiment_id)
        sql += " ORDER BY registered_at_utc ASC"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return tuple(dict(r) for r in rows)

    # ------------------------------------------------------------------ reads
    def list_reports(
        self,
        layer_id: str | None = None,
        experiment_id: str | None = None,
    ) -> tuple[BackfillReport, ...]:
        sql = "SELECT payload_json FROM backfill_reports WHERE 1=1"
        params: list[Any] = []
        if layer_id is not None:
            sql += " AND layer_id = ?"
            params.append(layer_id)
        if experiment_id is not None:
            sql += " AND experiment_id = ?"
            params.append(experiment_id)
        sql += " ORDER BY first_seen_at_utc ASC, report_key ASC"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return tuple(deserialize_report(str(r["payload_json"])) for r in rows)

    def count_reports(self, layer_id: str | None = None, experiment_id: str | None = None) -> int:
        sql = "SELECT COUNT(*) AS n FROM backfill_reports WHERE 1=1"
        params: list[Any] = []
        if layer_id is not None:
            sql += " AND layer_id = ?"
            params.append(layer_id)
        if experiment_id is not None:
            sql += " AND experiment_id = ?"
            params.append(experiment_id)
        with self._lock:
            row = self._conn.execute(sql, params).fetchone()
        return int(row["n"]) if row is not None else 0

    def duplicate_total(self, layer_id: str | None = None) -> int:
        sql = "SELECT COALESCE(SUM(duplicate_count), 0) AS n FROM backfill_reports"
        params: list[Any] = []
        if layer_id is not None:
            sql += " WHERE layer_id = ?"
            params.append(layer_id)
        with self._lock:
            row = self._conn.execute(sql, params).fetchone()
        return int(row["n"]) if row is not None else 0

    # -------------------------------------------------------------- decisions
    def append_decision(
        self,
        *,
        layer_id: str,
        experiment_id: str,
        action: str,
        reason_code: str,
        breaker_state: str,
        cooldown_remaining: int,
        pending_remaining: int,
        catalog_version: int | None,
        config_hash: str | None,
        evaluation_digest: str,
        detail: dict[str, Any],
        decided_at_utc: str | None = None,
    ) -> int:
        decision_key = f"DEC-{uuid.uuid4().hex[:16].upper()}"
        stamp = decided_at_utc or utc_now_iso()
        with self._lock, TransactionWalGuard(self._conn):
            cursor = self._conn.execute(
                """
                INSERT INTO readback_decisions (
                    decision_key, layer_id, experiment_id, action, reason_code,
                    breaker_state, cooldown_remaining, pending_remaining,
                    catalog_version, config_hash, evaluation_digest, detail_json, decided_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    decision_key,
                    layer_id,
                    experiment_id,
                    action,
                    reason_code,
                    breaker_state,
                    int(cooldown_remaining),
                    int(pending_remaining),
                    catalog_version,
                    config_hash,
                    evaluation_digest,
                    json.dumps(detail, ensure_ascii=False, sort_keys=True, default=str),
                    stamp,
                ),
            )
            return int(cursor.lastrowid)

    def list_decisions(self, layer_id: str | None = None, experiment_id: str | None = None) -> tuple[dict[str, Any], ...]:
        sql = "SELECT * FROM readback_decisions WHERE 1=1"
        params: list[Any] = []
        if layer_id is not None:
            sql += " AND layer_id = ?"
            params.append(layer_id)
        if experiment_id is not None:
            sql += " AND experiment_id = ?"
            params.append(experiment_id)
        sql += " ORDER BY decision_id ASC"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return tuple(dict(r) for r in rows)

    def record_decision_and_head(
        self,
        *,
        layer_id: str,
        experiment_id: str,
        action: str,
        reason_code: str,
        breaker_state: str,
        cooldown_remaining: int,
        pending_remaining: int,
        catalog_version: int | None,
        config_hash: str | None,
        evaluation_digest: str,
        detail: dict[str, Any],
        routed_to_control: bool,
        decided_at_utc: str | None = None,
    ) -> int:
        """Append a decision and atomically advance the authoritative routing head."""
        decision_key = f"DEC-{uuid.uuid4().hex[:16].upper()}"
        stamp = decided_at_utc or utc_now_iso()
        with self._lock, TransactionWalGuard(self._conn):
            cursor = self._conn.execute(
                """
                INSERT INTO readback_decisions (
                    decision_key, layer_id, experiment_id, action, reason_code,
                    breaker_state, cooldown_remaining, pending_remaining,
                    catalog_version, config_hash, evaluation_digest, detail_json, decided_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    decision_key,
                    layer_id,
                    experiment_id,
                    action,
                    reason_code,
                    breaker_state,
                    int(cooldown_remaining),
                    int(pending_remaining),
                    catalog_version,
                    config_hash,
                    evaluation_digest,
                    json.dumps(detail, ensure_ascii=False, sort_keys=True, default=str),
                    stamp,
                ),
            )
            decision_id = int(cursor.lastrowid)
            self._conn.execute(
                """
                INSERT INTO readback_routing_head (
                    layer_id, experiment_id, decision_id, action, reason_code,
                    breaker_state, routed_to_control, catalog_version, config_hash,
                    evaluation_digest, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(layer_id, experiment_id) DO UPDATE SET
                    decision_id = excluded.decision_id,
                    action = excluded.action,
                    reason_code = excluded.reason_code,
                    breaker_state = excluded.breaker_state,
                    routed_to_control = excluded.routed_to_control,
                    catalog_version = excluded.catalog_version,
                    config_hash = excluded.config_hash,
                    evaluation_digest = excluded.evaluation_digest,
                    updated_at_utc = excluded.updated_at_utc
                """,
                (
                    layer_id,
                    experiment_id,
                    decision_id,
                    action,
                    reason_code,
                    breaker_state,
                    1 if routed_to_control else 0,
                    catalog_version,
                    config_hash,
                    evaluation_digest,
                    stamp,
                ),
            )
        return decision_id

    def get_routing_head(self, layer_id: str, experiment_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM readback_routing_head WHERE layer_id = ? AND experiment_id = ?",
                (layer_id, experiment_id),
            ).fetchone()
        return dict(row) if row is not None else None

    def list_routing_heads(self, layer_id: str) -> tuple[dict[str, Any], ...]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM readback_routing_head WHERE layer_id = ? ORDER BY experiment_id ASC",
                (layer_id,),
            ).fetchall()
        return tuple(dict(r) for r in rows)

    def stats(self, layer_id: str) -> dict[str, Any]:
        with self._lock:
            reports = int(
                self._conn.execute(
                    "SELECT COUNT(*) AS n FROM backfill_reports WHERE layer_id = ?", (layer_id,)
                ).fetchone()["n"]
            )
            duplicates = int(
                self._conn.execute(
                    "SELECT COALESCE(SUM(duplicate_count),0) AS n FROM backfill_reports WHERE layer_id = ?",
                    (layer_id,),
                ).fetchone()["n"]
                or 0
            )
            pending = self.count_unresolved_pending(layer_id)
            decisions = int(
                self._conn.execute(
                    "SELECT COUNT(*) AS n FROM readback_decisions WHERE layer_id = ?", (layer_id,)
                ).fetchone()["n"]
            )
            batches = int(
                self._conn.execute(
                    "SELECT COUNT(*) AS n FROM backfill_batches WHERE layer_id = ?", (layer_id,)
                ).fetchone()["n"]
            )
        return {
            "layer_id": layer_id,
            "unique_reports": reports,
            "retry_duplicates": duplicates,
            "unresolved_pending": pending,
            "decisions": decisions,
            "batches": batches,
            "ledger_db_path": str(self.resolved_db_path),
        }

    def close(self) -> None:
        with self._lock:
            self._conn.close()
