"""Data contracts and error codes for mutually exclusive booklist slot allocation."""

from __future__ import annotations

from dataclasses import dataclass, field

TOTAL_LAYER_SLOTS = 10000

ERR_SLOT_OVERLAP = "ERR_SLOT_OVERLAP"
ERR_SLOT_RANGE_INVALID = "ERR_SLOT_RANGE_INVALID"
ERR_TRAFFIC_RATIO_INVALID = "ERR_TRAFFIC_RATIO_INVALID"
ERR_SLOT_CONSERVATION_MISMATCH = "ERR_SLOT_CONSERVATION_MISMATCH"
ERR_RULE_CONFLICT = "ERR_RULE_CONFLICT"
ERR_STALE_CONFIG_HASH = "ERR_STALE_CONFIG_HASH"
ERR_LAYER_NOT_FOUND = "ERR_LAYER_NOT_FOUND"


class SlotAllocationError(ValueError):
    """Domain error carrying a structured error code for slot allocation failures."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class VariantWeight:
    """Variant traffic share within a booklist recommendation experiment."""

    variant_id: str
    weight: float
    is_control: bool = False


@dataclass(frozen=True)
class ExperimentDemand:
    """Traffic slot demand for a single mutually exclusive experiment."""

    experiment_id: str
    layer_id: str
    traffic_ratio: float
    variants: tuple[VariantWeight, ...]
    pinned_range: tuple[int, int] | None = None
    is_tripped_to_control: bool = False
    description: str = ""


@dataclass(frozen=True)
class VariantSlotRange:
    """Half-open sub-interval [slot_start, slot_end) assigned to a variant."""

    variant_id: str
    slot_start: int
    slot_end: int
    is_control: bool = False

    @property
    def slot_count(self) -> int:
        return self.slot_end - self.slot_start


@dataclass(frozen=True)
class SlotInterval:
    """Half-open [slot_start, slot_end) slot block assigned to an experiment."""

    experiment_id: str
    layer_id: str
    slot_start: int
    slot_end: int
    control_variant_id: str
    variant_ranges: tuple[VariantSlotRange, ...]
    is_tripped_to_control: bool = False

    @property
    def slot_count(self) -> int:
        return self.slot_end - self.slot_start

    def contains(self, slot_index: int) -> bool:
        """Half-open containment check: slot_start <= slot_index < slot_end."""
        return self.slot_start <= slot_index < self.slot_end


@dataclass(frozen=True)
class TargetingRule:
    """Audience targeting or guardrail override rule that may collide on a segment."""

    rule_id: str
    layer_id: str
    audience_segment: str
    experiment_id: str
    priority_score: int
    rule_type: str = "standard_ab"
    action: str = "route_experiment"
    target_variant_id: str | None = None


@dataclass(frozen=True)
class RuleConflictRecord:
    """Deterministic arbitration record when multiple rules hit one segment."""

    layer_id: str
    audience_segment: str
    winning_rule_id: str
    winning_experiment_id: str
    losing_rule_ids: tuple[str, ...]
    reason: str


@dataclass(frozen=True)
class SlotAllocationSnapshot:
    """Immutable snapshot of mutually exclusive slot intervals for one layer."""

    layer_id: str
    total_slots: int
    catalog_version: int
    config_hash: str
    hash_salt: str
    intervals: tuple[SlotInterval, ...]
    unallocated_ranges: tuple[tuple[int, int], ...]
    resolved_rules: tuple[TargetingRule, ...] = field(default_factory=tuple)
    rule_conflicts: tuple[RuleConflictRecord, ...] = field(default_factory=tuple)
    conserved_slot_sum: int = 0
