"""Chapter-1 dropout circuit breaker package."""

from .contracts import (
    ERR_BREAKER_INVALID_STATE,
    STATE_CLOSED,
    STATE_TRIPPED_CONTROL,
    STATE_WARNING,
    TRIP_REASON_ALL_TREATMENT_DROPOUT,
    TRIP_REASON_BACKFILL_LATE_BREACH,
    TRIP_REASON_CONSECUTIVE_DROPOUT_BREACH,
    TRIP_REASON_MANUAL_OVERRIDE,
    TRIP_REASON_NONE,
    TRIP_REASON_READBACK_RESTORE,
    TRIP_REASON_SEVERE_DROPOUT_LIFT,
    TRIP_REASON_SRM_ALLOCATION_SKEW,
    BreakerPolicy,
    BreakerWindowState,
    TripEvaluationResult,
    TripSwitchError,
    TripVoucher,
)
from .service import DropoffTripSwitchService
from .trip_breaker import credit_elapsed_cooldown, evaluate_breaker_transition, initial_breaker_state

__all__ = [
    "BreakerPolicy",
    "BreakerWindowState",
    "DropoffTripSwitchService",
    "ERR_BREAKER_INVALID_STATE",
    "STATE_CLOSED",
    "STATE_TRIPPED_CONTROL",
    "STATE_WARNING",
    "TRIP_REASON_ALL_TREATMENT_DROPOUT",
    "TRIP_REASON_BACKFILL_LATE_BREACH",
    "TRIP_REASON_CONSECUTIVE_DROPOUT_BREACH",
    "TRIP_REASON_MANUAL_OVERRIDE",
    "TRIP_REASON_NONE",
    "TRIP_REASON_READBACK_RESTORE",
    "TRIP_REASON_SEVERE_DROPOUT_LIFT",
    "TRIP_REASON_SRM_ALLOCATION_SKEW",
    "TripEvaluationResult",
    "TripSwitchError",
    "TripVoucher",
    "credit_elapsed_cooldown",
    "evaluate_breaker_transition",
    "initial_breaker_state",
]
