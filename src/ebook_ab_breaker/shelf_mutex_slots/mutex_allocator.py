"""Mutually exclusive slot allocation, Hamilton rounding, and rule arbitration."""

from __future__ import annotations

from decimal import Decimal, ROUND_FLOOR, ROUND_HALF_UP
from typing import Iterable, Sequence

from ebook_ab_breaker.core.ebook_wal import canonical_config_hash

from .contracts import (
    ERR_SLOT_CONSERVATION_MISMATCH,
    ERR_SLOT_OVERLAP,
    ERR_SLOT_RANGE_INVALID,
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

RULE_TYPE_WEIGHTS: dict[str, int] = {
    "safety_breaker": 400,
    "emergency_pin": 300,
    "curation_whitelist": 200,
    "standard_ab": 100,
}


def hamilton_largest_remainder(weights: Sequence[tuple[str, Decimal]], target_total: int) -> dict[str, int]:
    """Allocate integer slots via Hamilton largest-remainder method.

    Guarantees exact conservation: sum(allocated.values()) == target_total.
    Deterministic tie-breaking uses descending remainder then ascending item_id.
    """
    if target_total < 0:
        raise SlotAllocationError(ERR_SLOT_CONSERVATION_MISMATCH, f"target_total must be >= 0, got {target_total}")
    if not weights:
        if target_total != 0:
            raise SlotAllocationError(ERR_SLOT_CONSERVATION_MISMATCH, "No items provided for non-zero target_total")
        return {}

    total_weight = sum((w for _, w in weights), Decimal("0"))
    if total_weight <= Decimal("0"):
        raise SlotAllocationError(ERR_TRAFFIC_RATIO_INVALID, "Sum of positive weights must exceed 0")

    exact_quotas: list[tuple[str, int, Decimal]] = []
    floor_sum = 0
    for item_id, weight in weights:
        if weight < Decimal("0"):
            raise SlotAllocationError(ERR_TRAFFIC_RATIO_INVALID, f"Negative weight for {item_id}: {weight}")
        quota = (weight * Decimal(target_total)) / total_weight
        floored = int(quota.to_integral_value(rounding=ROUND_FLOOR))
        remainder = quota - Decimal(floored)
        exact_quotas.append((item_id, floored, remainder))
        floor_sum += floored

    shortfall = target_total - floor_sum
    # Sort by descending remainder, then ascending item_id for deterministic tie-breaking.
    ranked = sorted(exact_quotas, key=lambda entry: (-entry[2], entry[0]))
    allocated: dict[str, int] = {item_id: floored for item_id, floored, _ in exact_quotas}
    for idx in range(shortfall):
        winner_id = ranked[idx][0]
        allocated[winner_id] += 1

    if sum(allocated.values()) != target_total:
        raise SlotAllocationError(
            ERR_SLOT_CONSERVATION_MISMATCH,
            f"Hamilton conservation failed: {sum(allocated.values())} != {target_total}",
        )
    return allocated


def validate_half_open_intervals(intervals: Sequence[SlotInterval], total_slots: int = TOTAL_LAYER_SLOTS) -> int:
    """Validate half-open [slot_start, slot_end) bounds and zero-overlap invariants."""
    if total_slots <= 0:
        raise SlotAllocationError(ERR_SLOT_RANGE_INVALID, f"total_slots must be positive, got {total_slots}")

    ordered = sorted(intervals, key=lambda iv: (iv.slot_start, iv.slot_end, iv.experiment_id))
    prev_end = 0
    total_covered = 0

    for iv in ordered:
        if iv.slot_start < 0 or iv.slot_end > total_slots or iv.slot_start >= iv.slot_end:
            raise SlotAllocationError(
                ERR_SLOT_RANGE_INVALID,
                f"Invalid half-open interval [{iv.slot_start}, {iv.slot_end}) for {iv.experiment_id}",
            )
        if iv.slot_start < prev_end:
            raise SlotAllocationError(
                ERR_SLOT_OVERLAP,
                f"Overlap detected at slot {iv.slot_start} for {iv.experiment_id} (prev_end={prev_end})",
            )
        prev_end = iv.slot_end
        total_covered += iv.slot_count

        v_cursor = iv.slot_start
        for vr in iv.variant_ranges:
            if vr.slot_start != v_cursor or vr.slot_end <= vr.slot_start or vr.slot_end > iv.slot_end:
                raise SlotAllocationError(
                    ERR_SLOT_OVERLAP,
                    f"Variant range [{vr.slot_start}, {vr.slot_end}) invalid inside [{iv.slot_start}, {iv.slot_end})",
                )
            v_cursor = vr.slot_end
        if v_cursor != iv.slot_end:
            raise SlotAllocationError(
                ERR_SLOT_CONSERVATION_MISMATCH,
                f"Variant ranges end at {v_cursor}, expected {iv.slot_end} for {iv.experiment_id}",
            )
    return total_covered


def arbitrate_targeting_rules(
    rules: Iterable[TargetingRule],
) -> tuple[tuple[TargetingRule, ...], tuple[RuleConflictRecord, ...]]:
    """Resolve multi-rule collisions deterministically independent of input order."""
    grouped: dict[tuple[str, str], list[TargetingRule]] = {}
    for rule in rules:
        key = (rule.layer_id, rule.audience_segment)
        grouped.setdefault(key, []).append(rule)

    winners: list[TargetingRule] = []
    conflicts: list[RuleConflictRecord] = []

    for (layer_id, segment) in sorted(grouped.keys()):
        candidates = grouped[(layer_id, segment)]
        ranked = sorted(
            candidates,
            key=lambda r: (
                -r.priority_score,
                -RULE_TYPE_WEIGHTS.get(r.rule_type, 0),
                r.rule_id,
            ),
        )
        winner = ranked[0]
        winners.append(winner)
        if len(ranked) > 1:
            losers = tuple(r.rule_id for r in ranked[1:])
            conflicts.append(
                RuleConflictRecord(
                    layer_id=layer_id,
                    audience_segment=segment,
                    winning_rule_id=winner.rule_id,
                    winning_experiment_id=winner.experiment_id,
                    losing_rule_ids=losers,
                    reason=(
                        f"priority_score={winner.priority_score}, "
                        f"rule_type={winner.rule_type}, tie_id={winner.rule_id}"
                    ),
                )
            )
    return tuple(winners), tuple(conflicts)


def _build_variant_ranges(
    experiment_id: str,
    slot_start: int,
    slot_end: int,
    variants: Sequence[VariantWeight],
) -> tuple[str, tuple[VariantSlotRange, ...]]:
    if not variants:
        raise SlotAllocationError(ERR_TRAFFIC_RATIO_INVALID, f"Experiment {experiment_id} has no variants")
    control_candidates = [v.variant_id for v in variants if v.is_control]
    control_variant_id = control_candidates[0] if control_candidates else variants[0].variant_id

    span = slot_end - slot_start
    ordered_variants = sorted(variants, key=lambda v: v.variant_id)
    weights = [(v.variant_id, Decimal(str(v.weight))) for v in ordered_variants]
    counts = hamilton_largest_remainder(weights, span)

    ranges: list[VariantSlotRange] = []
    cursor = slot_start
    for v in ordered_variants:
        cnt = counts[v.variant_id]
        if cnt <= 0:
            continue
        ranges.append(
            VariantSlotRange(
                variant_id=v.variant_id,
                slot_start=cursor,
                slot_end=cursor + cnt,
                is_control=v.is_control,
            )
        )
        cursor += cnt
    return control_variant_id, tuple(ranges)


def _subtract_occupied_ranges(
    total_slots: int,
    occupied: Sequence[tuple[int, int]],
) -> list[tuple[int, int]]:
    ordered = sorted(occupied)
    free: list[tuple[int, int]] = []
    cursor = 0
    for start, end in ordered:
        if start < cursor:
            raise SlotAllocationError(ERR_SLOT_OVERLAP, f"Pinned range [{start}, {end}) overlaps previous end {cursor}")
        if start > cursor:
            free.append((cursor, start))
        cursor = end
    if cursor < total_slots:
        free.append((cursor, total_slots))
    return free


def allocate_mutex_layer(
    layer_id: str,
    demands: Sequence[ExperimentDemand],
    rules: Sequence[TargetingRule] = (),
    total_slots: int = TOTAL_LAYER_SLOTS,
    catalog_version: int = 1,
    hash_salt: str = "ebook_shelf_salt_v1",
) -> SlotAllocationSnapshot:
    """Allocate zero-overlap half-open slots for all experiments in a traffic layer."""
    if total_slots <= 0:
        raise SlotAllocationError(ERR_SLOT_RANGE_INVALID, f"Invalid total_slots={total_slots}")

    layer_demands = sorted(
        (d for d in demands if d.layer_id == layer_id),
        key=lambda d: d.experiment_id,
    )
    pinned_intervals: list[SlotInterval] = []
    occupied_spans: list[tuple[int, int]] = []
    dynamic_demands: list[ExperimentDemand] = []
    pinned_slot_sum = 0

    for demand in layer_demands:
        if demand.traffic_ratio < 0.0 or demand.traffic_ratio > 1.0 + 1e-12:
            raise SlotAllocationError(
                ERR_TRAFFIC_RATIO_INVALID,
                f"Experiment {demand.experiment_id} traffic_ratio={demand.traffic_ratio} out of [0, 1]",
            )
        if demand.pinned_range is not None:
            p_start, p_end = demand.pinned_range
            if p_start < 0 or p_end > total_slots or p_start >= p_end:
                raise SlotAllocationError(
                    ERR_SLOT_RANGE_INVALID,
                    f"Invalid pinned_range [{p_start}, {p_end}) for {demand.experiment_id}",
                )
            occupied_spans.append((p_start, p_end))
            pinned_slot_sum += p_end - p_start
            ctrl_id, v_ranges = _build_variant_ranges(demand.experiment_id, p_start, p_end, demand.variants)
            pinned_intervals.append(
                SlotInterval(
                    experiment_id=demand.experiment_id,
                    layer_id=layer_id,
                    slot_start=p_start,
                    slot_end=p_end,
                    control_variant_id=ctrl_id,
                    variant_ranges=v_ranges,
                    is_tripped_to_control=demand.is_tripped_to_control,
                )
            )
        else:
            dynamic_demands.append(demand)

    free_ranges = _subtract_occupied_ranges(total_slots, occupied_spans)
    free_capacity = sum(end - start for start, end in free_ranges)

    dynamic_ratio_sum = sum((Decimal(str(d.traffic_ratio)) for d in dynamic_demands), Decimal("0"))
    pinned_ratio_equivalent = Decimal(pinned_slot_sum) / Decimal(total_slots)
    if pinned_ratio_equivalent + dynamic_ratio_sum > Decimal("1.000000001"):
        raise SlotAllocationError(
            ERR_TRAFFIC_RATIO_INVALID,
            f"Total traffic ratio exceeds 1.0: pinned={pinned_ratio_equivalent} + dynamic={dynamic_ratio_sum}",
        )

    dynamic_intervals: list[SlotInterval] = []
    if dynamic_demands and dynamic_ratio_sum > Decimal("0"):
        requested_dynamic_slots = int(
            (dynamic_ratio_sum * Decimal(total_slots)).to_integral_value(rounding=ROUND_HALF_UP)
        )
        requested_dynamic_slots = min(requested_dynamic_slots, free_capacity)
        if requested_dynamic_slots > 0:
            weights = [(d.experiment_id, Decimal(str(d.traffic_ratio))) for d in dynamic_demands]
            counts = hamilton_largest_remainder(weights, requested_dynamic_slots)
            demand_by_id = {d.experiment_id: d for d in dynamic_demands}

            # Pack dynamic experiments across available free contiguous spans.
            # Each experiment stays in one contiguous span if possible; if fragmented,
            # split cleanly into contiguous sub-blocks without overlap.
            free_idx = 0
            free_cursor = free_ranges[0][0] if free_ranges else 0
            for exp_id in sorted(counts.keys()):
                need = counts[exp_id]
                if need <= 0:
                    continue
                demand = demand_by_id[exp_id]
                while need > 0 and free_idx < len(free_ranges):
                    span_start, span_end = free_ranges[free_idx]
                    avail = span_end - max(free_cursor, span_start)
                    if avail <= 0:
                        free_idx += 1
                        if free_idx < len(free_ranges):
                            free_cursor = free_ranges[free_idx][0]
                        continue
                    take = min(need, avail)
                    seg_start = max(free_cursor, span_start)
                    seg_end = seg_start + take
                    ctrl_id, v_ranges = _build_variant_ranges(exp_id, seg_start, seg_end, demand.variants)
                    dynamic_intervals.append(
                        SlotInterval(
                            experiment_id=exp_id,
                            layer_id=layer_id,
                            slot_start=seg_start,
                            slot_end=seg_end,
                            control_variant_id=ctrl_id,
                            variant_ranges=v_ranges,
                            is_tripped_to_control=demand.is_tripped_to_control,
                        )
                    )
                    need -= take
                    free_cursor = seg_end
                    if free_cursor >= span_end:
                        free_idx += 1
                        if free_idx < len(free_ranges):
                            free_cursor = free_ranges[free_idx][0]

    all_intervals = tuple(sorted(pinned_intervals + dynamic_intervals, key=lambda iv: (iv.slot_start, iv.slot_end)))
    conserved_sum = validate_half_open_intervals(all_intervals, total_slots=total_slots)

    occupied_all = [(iv.slot_start, iv.slot_end) for iv in all_intervals]
    unallocated = tuple(_subtract_occupied_ranges(total_slots, occupied_all))

    layer_rules = [r for r in rules if r.layer_id == layer_id]
    resolved_rules, rule_conflicts = arbitrate_targeting_rules(layer_rules)

    config_payload = {
        "layer_id": layer_id,
        "total_slots": total_slots,
        "hash_salt": hash_salt,
        "intervals": [
            {
                "experiment_id": iv.experiment_id,
                "slot_start": iv.slot_start,
                "slot_end": iv.slot_end,
                "is_tripped_to_control": iv.is_tripped_to_control,
                "variants": [
                    (vr.variant_id, vr.slot_start, vr.slot_end, vr.is_control) for vr in iv.variant_ranges
                ],
            }
            for iv in all_intervals
        ],
        "resolved_rules": [
            (r.rule_id, r.audience_segment, r.experiment_id, r.priority_score, r.action) for r in resolved_rules
        ],
    }
    config_hash = canonical_config_hash(config_payload)

    return SlotAllocationSnapshot(
        layer_id=layer_id,
        total_slots=total_slots,
        catalog_version=catalog_version,
        config_hash=config_hash,
        hash_salt=hash_salt,
        intervals=all_intervals,
        unallocated_ranges=unallocated,
        resolved_rules=resolved_rules,
        rule_conflicts=rule_conflicts,
        conserved_slot_sum=conserved_sum,
    )
