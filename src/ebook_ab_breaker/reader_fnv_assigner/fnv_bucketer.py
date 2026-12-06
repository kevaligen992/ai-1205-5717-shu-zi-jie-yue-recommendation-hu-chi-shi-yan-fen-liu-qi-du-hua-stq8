"""Salted 64-bit FNV-1a hashing and half-open slot resolution for readers."""

from __future__ import annotations

from bisect import bisect_right
from typing import Sequence

from ebook_ab_breaker.shelf_mutex_slots.contracts import (
    SlotAllocationSnapshot,
    SlotInterval,
    TargetingRule,
)

from .contracts import (
    ERR_EMPTY_READER_ID,
    ERR_INVALID_TOTAL_SLOTS,
    REASON_BREAKER_TRIPPED_TO_CONTROL,
    REASON_MUTEX_SLOT_MATCH,
    REASON_RULE_OVERRIDE,
    REASON_UNALLOCATED_SLOT,
    DispersionReport,
    ReaderAssignerError,
    ReaderAssignmentDecision,
    ReaderAssignmentRequest,
)

FNV1A_64_OFFSET_BASIS = 14695981039346656037
FNV1A_64_PRIME = 1099511628211
FNV1A_64_MASK = 0xFFFFFFFFFFFFFFFF


def fnv1a_64(key: str) -> int:
    """Compute deterministic 64-bit FNV-1a hash over UTF-8 encoded key bytes."""
    hval = FNV1A_64_OFFSET_BASIS
    for byte in key.encode("utf-8"):
        hval ^= byte
        hval = (hval * FNV1A_64_PRIME) & FNV1A_64_MASK
    return hval


def compute_salted_slot(reader_id: str, layer_id: str, hash_salt: str, total_slots: int) -> tuple[int, int]:
    """Map (hash_salt, layer_id, reader_id) into [0, total_slots) via FNV-1a."""
    if not reader_id or not reader_id.strip():
        raise ReaderAssignerError(ERR_EMPTY_READER_ID, "reader_id must be a non-empty string")
    if total_slots <= 0:
        raise ReaderAssignerError(ERR_INVALID_TOTAL_SLOTS, f"total_slots must be positive, got {total_slots}")
    composite_key = f"{hash_salt}:{layer_id}:{reader_id}"
    digest = fnv1a_64(composite_key)
    slot_index = digest % total_slots
    return digest, slot_index


def _find_interval_for_slot(
    intervals: Sequence[SlotInterval],
    starts: Sequence[int],
    slot_index: int,
) -> SlotInterval | None:
    idx = bisect_right(starts, slot_index) - 1
    if idx < 0:
        return None
    candidate = intervals[idx]
    if candidate.contains(slot_index):
        return candidate
    return None


def _match_resolved_rule(
    rules: Sequence[TargetingRule],
    audience_segment: str,
) -> TargetingRule | None:
    for rule in rules:
        if rule.audience_segment == audience_segment:
            return rule
    return None


def assign_reader_from_snapshot(
    request: ReaderAssignmentRequest,
    snapshot: SlotAllocationSnapshot,
    interval_starts: Sequence[int] | None = None,
) -> ReaderAssignmentDecision:
    """Resolve deterministic experiment & variant assignment for a single reader."""
    digest, slot_index = compute_salted_slot(
        reader_id=request.reader_id,
        layer_id=request.layer_id,
        hash_salt=snapshot.hash_salt,
        total_slots=snapshot.total_slots,
    )
    starts = list(interval_starts) if interval_starts is not None else [iv.slot_start for iv in snapshot.intervals]

    # Check deterministic rule override first (already conflict-arbitrated in snapshot).
    matched_rule = _match_resolved_rule(snapshot.resolved_rules, request.audience_segment)
    if matched_rule is not None:
        target_iv = next((iv for iv in snapshot.intervals if iv.experiment_id == matched_rule.experiment_id), None)
        if target_iv is not None and target_iv.is_tripped_to_control:
            return ReaderAssignmentDecision(
                reader_id=request.reader_id,
                layer_id=request.layer_id,
                audience_segment=request.audience_segment,
                slot_index=slot_index,
                fnv64_digest=digest,
                experiment_id=target_iv.experiment_id,
                variant_id=target_iv.control_variant_id,
                is_control=True,
                routing_reason=REASON_BREAKER_TRIPPED_TO_CONTROL,
                catalog_version=snapshot.catalog_version,
                config_hash=snapshot.config_hash,
            )
        if matched_rule.action == "force_variant" and matched_rule.target_variant_id:
            is_ctrl = target_iv.control_variant_id == matched_rule.target_variant_id if target_iv else False
            return ReaderAssignmentDecision(
                reader_id=request.reader_id,
                layer_id=request.layer_id,
                audience_segment=request.audience_segment,
                slot_index=slot_index,
                fnv64_digest=digest,
                experiment_id=matched_rule.experiment_id,
                variant_id=matched_rule.target_variant_id,
                is_control=is_ctrl,
                routing_reason=REASON_RULE_OVERRIDE,
                catalog_version=snapshot.catalog_version,
                config_hash=snapshot.config_hash,
            )

    interval = _find_interval_for_slot(snapshot.intervals, starts, slot_index)
    if interval is None:
        return ReaderAssignmentDecision(
            reader_id=request.reader_id,
            layer_id=request.layer_id,
            audience_segment=request.audience_segment,
            slot_index=slot_index,
            fnv64_digest=digest,
            experiment_id=None,
            variant_id=None,
            is_control=True,
            routing_reason=REASON_UNALLOCATED_SLOT,
            catalog_version=snapshot.catalog_version,
            config_hash=snapshot.config_hash,
        )

    if interval.is_tripped_to_control:
        return ReaderAssignmentDecision(
            reader_id=request.reader_id,
            layer_id=request.layer_id,
            audience_segment=request.audience_segment,
            slot_index=slot_index,
            fnv64_digest=digest,
            experiment_id=interval.experiment_id,
            variant_id=interval.control_variant_id,
            is_control=True,
            routing_reason=REASON_BREAKER_TRIPPED_TO_CONTROL,
            catalog_version=snapshot.catalog_version,
            config_hash=snapshot.config_hash,
        )

    chosen_variant = interval.control_variant_id
    chosen_is_control = True
    for vr in interval.variant_ranges:
        if vr.slot_start <= slot_index < vr.slot_end:
            chosen_variant = vr.variant_id
            chosen_is_control = vr.is_control
            break

    return ReaderAssignmentDecision(
        reader_id=request.reader_id,
        layer_id=request.layer_id,
        audience_segment=request.audience_segment,
        slot_index=slot_index,
        fnv64_digest=digest,
        experiment_id=interval.experiment_id,
        variant_id=chosen_variant,
        is_control=chosen_is_control,
        routing_reason=REASON_MUTEX_SLOT_MATCH,
        catalog_version=snapshot.catalog_version,
        config_hash=snapshot.config_hash,
    )


def summarize_dispersion(layer_id: str, decisions: Sequence[ReaderAssignmentDecision]) -> DispersionReport:
    """Summarize experiment/variant distribution across a batch of assignments."""
    exp_counts: dict[str, int] = {}
    var_counts: dict[str, int] = {}
    unique_slots: set[int] = set()
    tripped_count = 0
    unallocated_count = 0

    for item in decisions:
        unique_slots.add(item.slot_index)
        if item.experiment_id is None:
            unallocated_count += 1
        else:
            exp_counts[item.experiment_id] = exp_counts.get(item.experiment_id, 0) + 1
        if item.variant_id is not None:
            var_key = f"{item.experiment_id}:{item.variant_id}"
            var_counts[var_key] = var_counts.get(var_key, 0) + 1
        if item.routing_reason == REASON_BREAKER_TRIPPED_TO_CONTROL:
            tripped_count += 1

    return DispersionReport(
        layer_id=layer_id,
        total_readers=len(decisions),
        unique_slots_hit=len(unique_slots),
        experiment_counts=exp_counts,
        variant_counts=var_counts,
        tripped_to_control_count=tripped_count,
        unallocated_count=unallocated_count,
    )
