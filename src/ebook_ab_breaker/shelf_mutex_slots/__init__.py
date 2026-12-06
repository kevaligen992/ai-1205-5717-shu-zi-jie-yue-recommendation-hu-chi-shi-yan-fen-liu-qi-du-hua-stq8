"""Mutually exclusive booklist slot allocation and rule arbitration package."""

from .contracts import (
    ERR_LAYER_NOT_FOUND,
    ERR_RULE_CONFLICT,
    ERR_SLOT_CONSERVATION_MISMATCH,
    ERR_SLOT_OVERLAP,
    ERR_SLOT_RANGE_INVALID,
    ERR_STALE_CONFIG_HASH,
    ERR_TRAFFIC_RATIO_INVALID,
    TOTAL_LAYER_SLOTS,
    ExperimentDemand,
    RuleConflictRecord,
    SlotAllocationError,
    SlotAllocationSnapshot,
    SlotInterval,
    TargetingRule,
    VariantSlotRange,
    VariantWeight,
)
from .service import ShelfMutexSlotsService

__all__ = [
    "ERR_LAYER_NOT_FOUND",
    "ERR_RULE_CONFLICT",
    "ERR_SLOT_CONSERVATION_MISMATCH",
    "ERR_SLOT_OVERLAP",
    "ERR_SLOT_RANGE_INVALID",
    "ERR_STALE_CONFIG_HASH",
    "ERR_TRAFFIC_RATIO_INVALID",
    "ExperimentDemand",
    "RuleConflictRecord",
    "ShelfMutexSlotsService",
    "SlotAllocationError",
    "SlotAllocationSnapshot",
    "SlotInterval",
    "TOTAL_LAYER_SLOTS",
    "TargetingRule",
    "VariantSlotRange",
    "VariantWeight",
]
