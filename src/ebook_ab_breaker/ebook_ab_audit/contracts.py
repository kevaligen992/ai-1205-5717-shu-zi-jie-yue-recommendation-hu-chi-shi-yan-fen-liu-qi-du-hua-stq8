"""Data contracts for tamper-evident audit snapshots and trip vouchers."""

from __future__ import annotations

from dataclasses import dataclass

ERR_AUDIT_CHAIN_BROKEN = "ERR_AUDIT_CHAIN_BROKEN"
ERR_AUDIT_NOT_FOUND = "ERR_AUDIT_NOT_FOUND"


class AuditStoreError(ValueError):
    """Domain error raised on audit integrity verification failure."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class AuditSlotSnapshotRecord:
    """Persisted record of an active zero-overlap slot allocation snapshot."""

    audit_id: int
    layer_id: str
    catalog_version: int
    config_hash: str
    total_slots: int
    conserved_slot_sum: int
    interval_count: int
    conflict_count: int
    tripped_experiments: tuple[str, ...]
    previous_digest: str
    entry_digest: str
    recorded_at_utc: str


@dataclass(frozen=True)
class AuditTripVoucherRecord:
    """Persisted record of a negative-dropout stop-loss circuit-breaker voucher."""

    voucher_id: str
    experiment_id: str
    layer_id: str
    control_variant_id: str
    trip_reason: str
    cuped_lift: float
    z_score: float
    srm_p_value: float | None
    previous_catalog_version: int
    effective_catalog_version: int
    effective_config_hash: str
    invalidated_modules: tuple[str, ...]
    issued_at_utc: str
    entry_digest: str


@dataclass(frozen=True)
class AuditChainVerification:
    """Result of verifying the SHA-256 hash chain over audit records."""

    valid: bool
    snapshot_entries_checked: int
    voucher_entries_checked: int
    broken_at_id: str | None = None
    reason: str = "OK"
