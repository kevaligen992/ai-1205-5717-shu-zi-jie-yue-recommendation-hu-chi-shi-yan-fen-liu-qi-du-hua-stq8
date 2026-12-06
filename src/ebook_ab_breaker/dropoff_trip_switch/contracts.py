"""Data contracts for the chapter-1 dropout circuit breaker state machine."""

from __future__ import annotations

from dataclasses import dataclass

STATE_CLOSED = "CLOSED"
STATE_WARNING = "WARNING"
STATE_TRIPPED_CONTROL = "TRIPPED_CONTROL"

TRIP_REASON_NONE = "NONE"
TRIP_REASON_SEVERE_DROPOUT_LIFT = "SEVERE_DROPOUT_LIFT"
TRIP_REASON_CONSECUTIVE_DROPOUT_BREACH = "CONSECUTIVE_DROPOUT_BREACH"
TRIP_REASON_ALL_TREATMENT_DROPOUT = "ALL_TREATMENT_DROPOUT"
TRIP_REASON_SRM_ALLOCATION_SKEW = "SRM_ALLOCATION_SKEW"
TRIP_REASON_MANUAL_OVERRIDE = "MANUAL_OVERRIDE"
TRIP_REASON_BACKFILL_LATE_BREACH = "BACKFILL_LATE_BREACH"
TRIP_REASON_READBACK_RESTORE = "READBACK_RESTORE"

ERR_BREAKER_INVALID_STATE = "ERR_BREAKER_INVALID_STATE"


class TripSwitchError(ValueError):
    """Domain error raised on invalid circuit breaker transitions."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class BreakerPolicy:
    """Configuration thresholds governing chapter-1 dropout tripping and cooldown."""

    consecutive_breaches_to_trip: int = 2
    cooldown_windows: int = 3
    severe_lift_immediate_trip: float = 0.12
    trip_on_srm: bool = True
    min_borrow_for_all_dropout_trip: int = 20


@dataclass(frozen=True)
class BreakerWindowState:
    """Mutable-history snapshot for one experiment's breaker state."""

    experiment_id: str
    layer_id: str
    state: str
    consecutive_breaches: int
    cooldown_remaining: int
    last_trip_reason: str
    catalog_version: int
    config_hash: str


@dataclass(frozen=True)
class TripVoucher:
    """Auditable stop-loss circuit-breaker voucher emitted on trip to control."""

    voucher_id: str
    experiment_id: str
    layer_id: str
    control_variant_id: str
    trip_reason: str
    cuped_lift: float
    z_score: float
    srm_p_value: float | None
    previous_catalog_version: int
    previous_config_hash: str
    effective_catalog_version: int
    effective_config_hash: str
    invalidated_modules: tuple[str, ...]
    issued_at_utc: str


@dataclass(frozen=True)
class TripEvaluationResult:
    """Result of evaluating one experiment window against breaker policy."""

    experiment_id: str
    layer_id: str
    previous_state: str
    current_state: str
    state_changed: bool
    routed_to_control: bool
    trip_reason: str
    cache_invalidation_required: bool
    next_catalog_version: int
    next_config_hash: str
    window_state: BreakerWindowState
    voucher: TripVoucher | None = None
