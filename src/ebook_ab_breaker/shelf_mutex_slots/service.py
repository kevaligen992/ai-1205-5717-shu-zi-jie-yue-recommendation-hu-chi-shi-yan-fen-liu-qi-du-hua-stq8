"""Public service facade for mutually exclusive slot allocation and lookup."""

from __future__ import annotations

from bisect import bisect_right
from typing import Sequence

from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey, canonical_config_hash

from .contracts import (
    ERR_LAYER_NOT_FOUND,
    ERR_SLOT_RANGE_INVALID,
    ERR_STALE_CONFIG_HASH,
    TOTAL_LAYER_SLOTS,
    ExperimentDemand,
    SlotAllocationError,
    SlotAllocationSnapshot,
    SlotInterval,
    TargetingRule,
    VariantSlotRange,
)
from .mutex_allocator import allocate_mutex_layer, validate_half_open_intervals


class ShelfMutexSlotsService:
    """Manages versioned mutex slot snapshots and cache-keyed slot lookups."""

    def __init__(self) -> None:
        self._snapshots: dict[str, SlotAllocationSnapshot] = {}
        self._interval_starts: dict[str, list[int]] = {}
        self._active_keys: dict[str, CacheInvalidationKey] = {}

    def allocate_layer(
        self,
        layer_id: str,
        demands: Sequence[ExperimentDemand],
        rules: Sequence[TargetingRule] = (),
        total_slots: int = TOTAL_LAYER_SLOTS,
        catalog_version: int = 1,
        hash_salt: str = "ebook_shelf_salt_v1",
    ) -> SlotAllocationSnapshot:
        """Allocate and cache an immutable half-open slot snapshot for a layer."""
        snapshot = allocate_mutex_layer(
            layer_id=layer_id,
            demands=demands,
            rules=rules,
            total_slots=total_slots,
            catalog_version=catalog_version,
            hash_salt=hash_salt,
        )
        self._store_snapshot(snapshot)
        return snapshot

    def _store_snapshot(self, snapshot: SlotAllocationSnapshot) -> None:
        self._snapshots[snapshot.layer_id] = snapshot
        self._interval_starts[snapshot.layer_id] = [iv.slot_start for iv in snapshot.intervals]
        self._active_keys[snapshot.layer_id] = CacheInvalidationKey(
            catalog_version=snapshot.catalog_version,
            config_hash=snapshot.config_hash,
        )

    def get_snapshot(
        self,
        layer_id: str,
        expected_key: CacheInvalidationKey | None = None,
    ) -> SlotAllocationSnapshot:
        """Return active snapshot, rejecting stale (catalog_version, config_hash) tokens."""
        if layer_id not in self._snapshots:
            raise SlotAllocationError(ERR_LAYER_NOT_FOUND, f"No snapshot cached for layer {layer_id}")
        snapshot = self._snapshots[layer_id]
        if expected_key is not None:
            current_key = self._active_keys.get(layer_id)
            if not expected_key.matches(current_key):
                raise SlotAllocationError(
                    ERR_STALE_CONFIG_HASH,
                    f"Stale key {expected_key.token()} != active {current_key.token() if current_key else 'none'}",
                )
        return snapshot

    def lookup_slot(
        self,
        layer_id: str,
        slot_index: int,
        expected_key: CacheInvalidationKey | None = None,
    ) -> tuple[SlotInterval | None, VariantSlotRange | None]:
        """Locate the experiment interval and variant range for a half-open slot index."""
        snapshot = self.get_snapshot(layer_id, expected_key=expected_key)
        if slot_index < 0 or slot_index >= snapshot.total_slots:
            raise SlotAllocationError(
                ERR_SLOT_RANGE_INVALID,
                f"Slot index {slot_index} outside [0, {snapshot.total_slots})",
            )
        starts = self._interval_starts[layer_id]
        idx = bisect_right(starts, slot_index) - 1
        if idx < 0:
            return None, None
        interval = snapshot.intervals[idx]
        if not interval.contains(slot_index):
            return None, None
        if interval.is_tripped_to_control:
            for vr in interval.variant_ranges:
                if vr.variant_id == interval.control_variant_id:
                    return interval, vr
        for vr in interval.variant_ranges:
            if vr.slot_start <= slot_index < vr.slot_end:
                return interval, vr
        return interval, None

    def apply_breaker_trip(
        self,
        layer_id: str,
        tripped_experiment_ids: set[str],
        new_catalog_version: int,
    ) -> SlotAllocationSnapshot:
        """Mark tripped experiments as routed to control and bump cache invalidation key."""
        current = self.get_snapshot(layer_id)
        updated_intervals = tuple(
            SlotInterval(
                experiment_id=iv.experiment_id,
                layer_id=iv.layer_id,
                slot_start=iv.slot_start,
                slot_end=iv.slot_end,
                control_variant_id=iv.control_variant_id,
                variant_ranges=iv.variant_ranges,
                is_tripped_to_control=(iv.experiment_id in tripped_experiment_ids or iv.is_tripped_to_control),
            )
            for iv in current.intervals
        )
        validate_half_open_intervals(updated_intervals, total_slots=current.total_slots)
        new_hash = canonical_config_hash(
            {
                "layer_id": current.layer_id,
                "total_slots": current.total_slots,
                "hash_salt": current.hash_salt,
                "intervals": [
                    (iv.experiment_id, iv.slot_start, iv.slot_end, iv.is_tripped_to_control)
                    for iv in updated_intervals
                ],
                "resolved_rules": [(r.rule_id, r.experiment_id) for r in current.resolved_rules],
            }
        )
        updated = SlotAllocationSnapshot(
            layer_id=current.layer_id,
            total_slots=current.total_slots,
            catalog_version=new_catalog_version,
            config_hash=new_hash,
            hash_salt=current.hash_salt,
            intervals=updated_intervals,
            unallocated_ranges=current.unallocated_ranges,
            resolved_rules=current.resolved_rules,
            rule_conflicts=current.rule_conflicts,
            conserved_slot_sum=current.conserved_slot_sum,
        )
        self._store_snapshot(updated)
        return updated

    def adopt_snapshot(self, snapshot: SlotAllocationSnapshot) -> None:
        """Adopt a persisted snapshot (e.g. reloaded from the catalog after restart).

        The in-memory slot service otherwise only knows snapshots allocated in this
        process; the readback/ramp orchestrator uses this to restore the cached
        interval index for a catalog-committed snapshot.
        """
        self._store_snapshot(snapshot)

    def restore_experiment_split(
        self,
        layer_id: str,
        restored_experiment_ids: set[str] | frozenset[str] | tuple[str, ...],
        new_catalog_version: int,
    ) -> SlotAllocationSnapshot:
        """Clear the breaker-to-control flag for read-back-approved experiments.

        This is the symmetric counterpart of :meth:`apply_breaker_trip`: an
        experiment whose late backfill is clean and whose cooldown has elapsed
        resumes its original A/B split (treatment variants receive FNV-routed
        traffic again).  The slot geometry is unchanged; only the routing flag
        and the composite ``(catalog_version, config_hash)`` key advance.
        """
        restored = set(restored_experiment_ids)
        current = self.get_snapshot(layer_id)
        updated_intervals = tuple(
            SlotInterval(
                experiment_id=iv.experiment_id,
                layer_id=iv.layer_id,
                slot_start=iv.slot_start,
                slot_end=iv.slot_end,
                control_variant_id=iv.control_variant_id,
                variant_ranges=iv.variant_ranges,
                is_tripped_to_control=(
                    False if iv.experiment_id in restored else iv.is_tripped_to_control
                ),
            )
            for iv in current.intervals
        )
        validate_half_open_intervals(updated_intervals, total_slots=current.total_slots)
        new_hash = canonical_config_hash(
            {
                "layer_id": current.layer_id,
                "total_slots": current.total_slots,
                "hash_salt": current.hash_salt,
                "intervals": [
                    (iv.experiment_id, iv.slot_start, iv.slot_end, iv.is_tripped_to_control)
                    for iv in updated_intervals
                ],
                "resolved_rules": [(r.rule_id, r.experiment_id) for r in current.resolved_rules],
                "restore": sorted(restored),
            }
        )
        updated = SlotAllocationSnapshot(
            layer_id=current.layer_id,
            total_slots=current.total_slots,
            catalog_version=new_catalog_version,
            config_hash=new_hash,
            hash_salt=current.hash_salt,
            intervals=updated_intervals,
            unallocated_ranges=current.unallocated_ranges,
            resolved_rules=current.resolved_rules,
            rule_conflicts=current.rule_conflicts,
            conserved_slot_sum=current.conserved_slot_sum,
        )
        self._store_snapshot(updated)
        return updated

    def invalidate_cache(self, layer_id: str | None = None) -> None:
        """Clear cached snapshots on catalog version rollback or reset."""
        if layer_id is None:
            self._snapshots.clear()
            self._interval_starts.clear()
            self._active_keys.clear()
        else:
            self._snapshots.pop(layer_id, None)
            self._interval_starts.pop(layer_id, None)
            self._active_keys.pop(layer_id, None)
