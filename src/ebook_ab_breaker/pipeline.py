"""End-to-end orchestration pipeline linking all 7 domain subpackages."""

from __future__ import annotations

import os
from dataclasses import asdict
from pathlib import Path
from typing import Any, Mapping, Sequence

from ebook_ab_breaker.borrow_srm_detector import (
    BorrowSrmDetectorService,
    SrmCheckResult,
    VariantTrafficObservation,
)
from ebook_ab_breaker.core.ebook_wal import (
    CacheInvalidationKey,
    atomic_write_json,
    read_json_safe,
    resolve_writable_dir,
)
from ebook_ab_breaker.dropoff_trip_switch import (
    BreakerPolicy,
    DropoffTripSwitchService,
    TripEvaluationResult,
)
from ebook_ab_breaker.dropout_burn_monitor import (
    BorrowOutcomeRecord,
    DropoutBurnMonitorService,
    ExperimentDropoutReport,
    ReaderHistoryEvent,
)
from ebook_ab_breaker.ebook_ab_audit import EbookAbAuditService
from ebook_ab_breaker.ebook_exp_catalog import EbookExpCatalogService
from ebook_ab_breaker.reader_fnv_assigner import (
    ReaderAssignmentRequest,
    ReaderFnvAssignerService,
)
from ebook_ab_breaker.shelf_mutex_slots import (
    TOTAL_LAYER_SLOTS,
    ExperimentDemand,
    ShelfMutexSlotsService,
    SlotAllocationSnapshot,
    TargetingRule,
    VariantWeight,
)


def load_runtime_config(config_path: str | Path | None = None) -> dict[str, Any]:
    """Load runtime config JSON or fall back to built-in production defaults."""
    defaults: dict[str, Any] = {
        "total_slots": TOTAL_LAYER_SLOTS,
        "default_layer_id": "shelf_home_rec_v1",
        "cuped": {
            "eps": 1e-9,
            "min_sample_size": 20,
            "dropout_lift_trip_threshold": 0.04,
            "z_trip_threshold": 2.3263478740408408,
        },
        "srm": {
            "alpha": 0.001,
            "min_total_observations": 50,
        },
        "breaker": {
            "consecutive_breaches_to_trip": 2,
            "cooldown_windows": 3,
            "severe_lift_immediate_trip": 0.12,
        },
    }
    candidate = config_path or os.environ.get("EBOOK_AB_CONFIG")
    if candidate:
        loaded = read_json_safe(candidate, default=None)
        if isinstance(loaded, dict):
            for section in ("cuped", "srm", "breaker"):
                if isinstance(loaded.get(section), dict):
                    defaults[section].update(loaded[section])
            for scalar in ("total_slots", "default_layer_id"):
                if scalar in loaded:
                    defaults[scalar] = loaded[scalar]
    return defaults


def parse_demands(raw_demands: Sequence[Mapping[str, Any]], default_layer_id: str) -> list[ExperimentDemand]:
    """Parse JSON experiment demand objects into strongly typed ExperimentDemand contracts."""
    demands: list[ExperimentDemand] = []
    for item in raw_demands:
        variants = tuple(
            VariantWeight(
                variant_id=str(v["variant_id"]),
                weight=float(v["weight"]),
                is_control=bool(v.get("is_control", False)),
            )
            for v in item["variants"]
        )
        pinned = item.get("pinned_range")
        pinned_tuple = (int(pinned[0]), int(pinned[1])) if pinned is not None else None
        demands.append(
            ExperimentDemand(
                experiment_id=str(item["experiment_id"]),
                layer_id=str(item.get("layer_id", default_layer_id)),
                traffic_ratio=float(item["traffic_ratio"]),
                variants=variants,
                pinned_range=pinned_tuple,
                is_tripped_to_control=bool(item.get("is_tripped_to_control", False)),
                description=str(item.get("description", "")),
            )
        )
    return demands


def parse_rules(raw_rules: Sequence[Mapping[str, Any]], default_layer_id: str) -> list[TargetingRule]:
    """Parse JSON targeting rules into TargetingRule contracts."""
    return [
        TargetingRule(
            rule_id=str(r["rule_id"]),
            layer_id=str(r.get("layer_id", default_layer_id)),
            audience_segment=str(r["audience_segment"]),
            experiment_id=str(r["experiment_id"]),
            priority_score=int(r["priority_score"]),
            rule_type=str(r.get("rule_type", "standard_ab")),
            action=str(r.get("action", "route_experiment")),
            target_variant_id=r.get("target_variant_id"),
        )
        for r in raw_rules
    ]


def parse_borrow_outcomes(raw_outcomes: Sequence[Mapping[str, Any]]) -> list[BorrowOutcomeRecord]:
    """Parse JSON reader borrow and chapter-1 dropout records."""
    records: list[BorrowOutcomeRecord] = []
    for rec in raw_outcomes:
        history = tuple(
            ReaderHistoryEvent(
                reader_id=str(rec["reader_id"]),
                event_ts=int(h["event_ts"]),
                chapter_completion_rate=float(h["chapter_completion_rate"]),
            )
            for h in rec.get("history_events", ())
        )
        records.append(
            BorrowOutcomeRecord(
                reader_id=str(rec["reader_id"]),
                experiment_id=str(rec["experiment_id"]),
                variant_id=str(rec["variant_id"]),
                is_control=bool(rec["is_control"]),
                exposure_ts=int(rec["exposure_ts"]),
                borrowed=bool(rec["borrowed"]),
                chapter1_dropout=bool(rec["chapter1_dropout"]),
                history_events=history,
            )
        )
    return records


class EbookAbPipeline:
    """Coordinates mutex allocation, FNV bucketing, CUPED monitoring, SRM, tripping, and audit."""

    def __init__(
        self,
        state_dir: str | Path | None = None,
        config_path: str | Path | None = None,
    ) -> None:
        self.config = load_runtime_config(config_path)
        self.state_dir = resolve_writable_dir(state_dir)

        cuped_cfg = self.config["cuped"]
        srm_cfg = self.config["srm"]
        breaker_cfg = self.config["breaker"]

        self.slots_service = ShelfMutexSlotsService()
        self.assigner_service = ReaderFnvAssignerService()
        self.monitor_service = DropoutBurnMonitorService(
            eps=float(cuped_cfg["eps"]),
            min_sample_size=int(cuped_cfg["min_sample_size"]),
            dropout_lift_trip_threshold=float(cuped_cfg["dropout_lift_trip_threshold"]),
            z_trip_threshold=float(cuped_cfg["z_trip_threshold"]),
        )
        self.srm_service = BorrowSrmDetectorService(
            alpha=float(srm_cfg["alpha"]),
            min_total_observations=int(srm_cfg["min_total_observations"]),
        )
        self.breaker_service = DropoffTripSwitchService(
            BreakerPolicy(
                consecutive_breaches_to_trip=int(breaker_cfg["consecutive_breaches_to_trip"]),
                cooldown_windows=int(breaker_cfg["cooldown_windows"]),
                severe_lift_immediate_trip=float(breaker_cfg["severe_lift_immediate_trip"]),
            )
        )
        self.catalog_service = EbookExpCatalogService(self.state_dir / "ebook_catalog.db")
        self.audit_service = EbookAbAuditService(self.state_dir / "ebook_ab_audit.db")

    def close(self) -> None:
        self.catalog_service.close()
        self.audit_service.close()

    def run_scenario(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Execute full end-to-end allocation, assignment, guardrail evaluation, and trip propagation."""
        default_layer = str(payload.get("layer_id", self.config["default_layer_id"]))
        total_slots = int(payload.get("total_slots", self.config["total_slots"]))
        hash_salt = str(payload.get("hash_salt", "ebook_shelf_salt_v1"))

        demands = parse_demands(payload.get("experiments", ()), default_layer)
        rules = parse_rules(payload.get("targeting_rules", ()), default_layer)
        outcomes = parse_borrow_outcomes(payload.get("borrow_outcomes", ()))

        prior_version = self.catalog_service.get_active_version(default_layer)
        initial_version = prior_version + 1
        snapshot = self.slots_service.allocate_layer(
            layer_id=default_layer,
            demands=demands,
            rules=rules,
            total_slots=total_slots,
            catalog_version=initial_version,
            hash_salt=hash_salt,
        )
        _, initial_event = self.catalog_service.publish_snapshot(
            snapshot=snapshot,
            reason="initial_layer_allocation",
            expected_prior_version=prior_version,
        )
        self.audit_service.record_snapshot(snapshot)
        self.assigner_service.sync_snapshot_key(snapshot)

        active_key = CacheInvalidationKey(snapshot.catalog_version, snapshot.config_hash)

        # Assign initial batch of reader requests if provided.
        raw_readers = payload.get("reader_requests", ())
        reader_reqs = [
            ReaderAssignmentRequest(
                reader_id=str(r["reader_id"]),
                layer_id=str(r.get("layer_id", default_layer)),
                audience_segment=str(r.get("audience_segment", "general")),
                request_ts=int(r.get("request_ts", 0)),
            )
            for r in raw_readers
        ]
        pre_decisions, pre_dispersion = self.assigner_service.assign_batch(
            reader_reqs,
            snapshot,
            require_active_key=active_key,
        )

        # Evaluate SRM and CUPED chapter-1 dropout per experiment.
        srm_overrides = payload.get("srm_observed_counts", {})
        dropout_reports: dict[str, ExperimentDropoutReport] = {}
        srm_reports: dict[str, SrmCheckResult] = {}
        trip_results: dict[str, TripEvaluationResult] = {}
        tripped_ids: set[str] = set()

        for iv in snapshot.intervals:
            exp_id = iv.experiment_id
            exp_outcomes = [o for o in outcomes if o.experiment_id == exp_id]

            if exp_id in srm_overrides:
                obs_counts = {str(k): int(v) for k, v in srm_overrides[exp_id].items()}
            else:
                obs_counts = {}
                for o in exp_outcomes:
                    obs_counts[o.variant_id] = obs_counts.get(o.variant_id, 0) + 1

            srm_res = self.srm_service.check_from_slot_interval(iv, obs_counts)
            srm_reports[exp_id] = srm_res

            drop_rep = self.monitor_service.evaluate_experiment(
                experiment_id=exp_id,
                records=exp_outcomes,
                key=active_key,
                expected_key=active_key,
            )
            dropout_reports[exp_id] = drop_rep

            trip_res = self.breaker_service.evaluate(
                layer_id=default_layer,
                dropout_report=drop_rep,
                srm_result=srm_res,
                active_key=active_key,
            )
            trip_results[exp_id] = trip_res
            if trip_res.routed_to_control:
                tripped_ids.add(exp_id)

        # Cross-module propagation: if any experiment tripped, bump catalog version &
        # invalidate downstream caches in shelf_mutex_slots, reader_fnv_assigner, dropout_burn_monitor.
        invalidation_events = [asdict(initial_event)]
        effective_snapshot: SlotAllocationSnapshot = snapshot
        if tripped_ids:
            next_version = self.catalog_service.get_active_version(default_layer) + 1
            effective_snapshot = self.slots_service.apply_breaker_trip(
                layer_id=default_layer,
                tripped_experiment_ids=tripped_ids,
                new_catalog_version=next_version,
            )
            _, trip_event = self.catalog_service.publish_snapshot(
                snapshot=effective_snapshot,
                reason=f"breaker_tripped:{','.join(sorted(tripped_ids))}",
                expected_prior_version=snapshot.catalog_version,
            )
            invalidation_events.append(asdict(trip_event))
            self.audit_service.record_snapshot(effective_snapshot)

            new_key = CacheInvalidationKey(effective_snapshot.catalog_version, effective_snapshot.config_hash)
            assigner_invalidated = self.assigner_service.sync_snapshot_key(effective_snapshot)
            monitor_invalidations = {
                exp_id: self.monitor_service.sync_version(exp_id, new_key)
                for exp_id in dropout_reports
            }
            for tr in trip_results.values():
                if tr.voucher is not None:
                    self.audit_service.record_trip_voucher(tr.voucher)
        else:
            assigner_invalidated = False
            monitor_invalidations = {exp_id: False for exp_id in dropout_reports}

        effective_key = CacheInvalidationKey(
            effective_snapshot.catalog_version,
            effective_snapshot.config_hash,
        )
        post_decisions, post_dispersion = self.assigner_service.assign_batch(
            reader_reqs,
            effective_snapshot,
            require_active_key=effective_key,
        )

        integrity = self.audit_service.verify_integrity()
        manifest_path = self.audit_service.export_manifest(self.state_dir)
        summary_path = atomic_write_json(
            self.state_dir / "latest_run_summary.json",
            {
                "layer_id": default_layer,
                "initial_version": snapshot.catalog_version,
                "effective_version": effective_snapshot.catalog_version,
                "effective_config_hash": effective_snapshot.config_hash,
                "tripped_experiments": sorted(tripped_ids),
                "conserved_slot_sum": effective_snapshot.conserved_slot_sum,
            },
        )

        return {
            "layer_id": default_layer,
            "state_dir": str(self.state_dir),
            "initial_snapshot": asdict(snapshot),
            "effective_snapshot": asdict(effective_snapshot),
            "pre_trip_dispersion": asdict(pre_dispersion),
            "post_trip_dispersion": asdict(post_dispersion),
            "pre_trip_decisions_sample": [asdict(d) for d in pre_decisions[:10]],
            "post_trip_decisions_sample": [asdict(d) for d in post_decisions[:10]],
            "srm_reports": {k: asdict(v) for k, v in srm_reports.items()},
            "dropout_reports": {k: asdict(v) for k, v in dropout_reports.items()},
            "trip_results": {k: asdict(v) for k, v in trip_results.items()},
            "cache_propagation": {
                "assigner_cache_invalidated": assigner_invalidated,
                "assigner_total_invalidations": self.assigner_service.cache_invalidations,
                "monitor_invalidations": monitor_invalidations,
                "monitor_total_invalidations": self.monitor_service.cache_invalidations,
                "invalidation_events": invalidation_events,
            },
            "audit": {
                "integrity": asdict(integrity),
                "snapshot_count": len(self.audit_service.list_snapshots()),
                "voucher_count": len(self.audit_service.list_vouchers()),
                "manifest_path": str(manifest_path),
                "summary_path": str(summary_path),
            },
        }
