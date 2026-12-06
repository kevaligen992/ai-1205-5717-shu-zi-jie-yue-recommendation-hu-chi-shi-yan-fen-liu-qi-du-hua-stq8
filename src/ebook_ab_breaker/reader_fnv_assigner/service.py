"""Public service facade for salted FNV-1a reader assignment with versioned cache."""

from __future__ import annotations

from dataclasses import replace
from typing import Sequence

from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey
from ebook_ab_breaker.shelf_mutex_slots.contracts import SlotAllocationSnapshot

from .contracts import (
    ERR_STALE_ASSIGNER_CACHE,
    DispersionReport,
    ReaderAssignerError,
    ReaderAssignmentDecision,
    ReaderAssignmentRequest,
)
from .fnv_bucketer import assign_reader_from_snapshot, summarize_dispersion


class ReaderFnvAssignerService:
    """Assigns readers to mutex slots and invalidates caches on (catalog_version, config_hash) change."""

    def __init__(self) -> None:
        self._active_keys: dict[str, CacheInvalidationKey] = {}
        self._decision_cache: dict[tuple[str, str, str, int, str], ReaderAssignmentDecision] = {}
        self._starts_cache: dict[str, list[int]] = {}
        self._cache_invalidations: int = 0

    @property
    def cache_invalidations(self) -> int:
        return self._cache_invalidations

    def sync_snapshot_key(self, snapshot: SlotAllocationSnapshot) -> bool:
        """Synchronize assigner cache with snapshot (catalog_version, config_hash).

        Returns True if an existing layer cache was invalidated.
        """
        new_key = CacheInvalidationKey(
            catalog_version=snapshot.catalog_version,
            config_hash=snapshot.config_hash,
        )
        old_key = self._active_keys.get(snapshot.layer_id)
        invalidated = False
        if old_key is not None and not old_key.matches(new_key):
            self.invalidate_layer(snapshot.layer_id)
            invalidated = True
        self._active_keys[snapshot.layer_id] = new_key
        self._starts_cache[snapshot.layer_id] = [iv.slot_start for iv in snapshot.intervals]
        return invalidated

    def assign_reader(
        self,
        request: ReaderAssignmentRequest,
        snapshot: SlotAllocationSnapshot,
        require_active_key: CacheInvalidationKey | None = None,
    ) -> ReaderAssignmentDecision:
        """Assign a single reader, validating cache version alignment."""
        snap_key = CacheInvalidationKey(snapshot.catalog_version, snapshot.config_hash)
        if require_active_key is not None and not require_active_key.matches(snap_key):
            raise ReaderAssignerError(
                ERR_STALE_ASSIGNER_CACHE,
                f"Snapshot key {snap_key.token()} mismatches required {require_active_key.token()}",
            )
        self.sync_snapshot_key(snapshot)

        cache_key = (
            request.layer_id,
            request.reader_id,
            request.audience_segment,
            snapshot.catalog_version,
            snapshot.config_hash,
        )
        cached = self._decision_cache.get(cache_key)
        if cached is not None:
            return replace(cached, cache_hit=True)

        starts = self._starts_cache.get(snapshot.layer_id)
        decision = assign_reader_from_snapshot(request, snapshot, interval_starts=starts)
        self._decision_cache[cache_key] = decision
        return decision

    def assign_batch(
        self,
        requests: Sequence[ReaderAssignmentRequest],
        snapshot: SlotAllocationSnapshot,
        require_active_key: CacheInvalidationKey | None = None,
    ) -> tuple[tuple[ReaderAssignmentDecision, ...], DispersionReport]:
        """Assign a batch of reader requests and return dispersion report."""
        decisions = tuple(
            self.assign_reader(req, snapshot, require_active_key=require_active_key)
            for req in requests
        )
        report = summarize_dispersion(snapshot.layer_id, decisions)
        return decisions, report

    def invalidate_layer(self, layer_id: str) -> None:
        """Evict all cached decisions for a layer upon breaker trip or catalog bump."""
        stale_keys = [k for k in self._decision_cache if k[0] == layer_id]
        for k in stale_keys:
            del self._decision_cache[k]
        self._starts_cache.pop(layer_id, None)
        self._active_keys.pop(layer_id, None)
        self._cache_invalidations += 1
