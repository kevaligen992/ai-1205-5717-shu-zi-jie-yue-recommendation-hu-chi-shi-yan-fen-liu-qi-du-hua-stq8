"""Facade orchestrating late-backfill ingestion, versioned evaluation, and ramp.

Thread-safety / consistency model
---------------------------------
All mutating read-back work for one layer runs inside a per-layer
``threading.RLock``.  The critical section covers durable dedup writes,
versioned CUPED evaluation, breaker state transitions, catalog snapshot
publication (trip *or* restore), audit/propagation, and binding the breaker
state to the published ``(catalog_version, config_hash)`` key.  Reader routing
through :meth:`route_readers` takes the same lock and reads the freshly committed
catalog snapshot, so a concurrent backfill and restore can never make the
assigner adopt a breaker conclusion that does not correspond to the dropout
evaluation that produced it.  The SQLite ledger additionally provides
primary-key dedup across processes and restarts.
"""

from __future__ import annotations

import threading
import uuid
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any, Mapping, Sequence

from ebook_ab_breaker.borrow_srm_detector.contracts import SrmCheckResult
from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey, resolve_writable_dir, utc_now_iso
from ebook_ab_breaker.dropoff_trip_switch.contracts import (
    STATE_CLOSED,
    STATE_TRIPPED_CONTROL,
    TRIP_REASON_BACKFILL_LATE_BREACH,
    BreakerPolicy,
    TripEvaluationResult,
)
from ebook_ab_breaker.dropoff_trip_switch.service import DropoffTripSwitchService
from ebook_ab_breaker.dropout_burn_monitor.service import DropoutBurnMonitorService
from ebook_ab_breaker.ebook_ab_audit.service import EbookAbAuditService
from ebook_ab_breaker.ebook_exp_catalog.contracts import CatalogError
from ebook_ab_breaker.ebook_exp_catalog.service import EbookExpCatalogService
from ebook_ab_breaker.reader_fnv_assigner.contracts import ReaderAssignmentRequest
from ebook_ab_breaker.reader_fnv_assigner.service import ReaderFnvAssignerService
from ebook_ab_breaker.shelf_mutex_slots.contracts import SlotAllocationError, SlotAllocationSnapshot
from ebook_ab_breaker.shelf_mutex_slots.service import ShelfMutexSlotsService

from .contracts import (
    ACTION_ALREADY_OPEN,
    ACTION_KEEP_BACKFILL_RISK,
    ACTION_RESTORE_SPLIT,
    ERR_READBACK_STATE,
    BackfillIngestResult,
    BackfillReport,
    BackfillReadbackError,
    BackfillSubmission,
    ReadbackPolicy,
    ReadbackProcessResult,
    ReadbackRampDecision,
    RoutingConclusion,
)
from .ledger import BackfillReadbackLedger
from .parsing import parse_backfill_submission
from .readback import decide_readback_plan, evaluation_digest, choose_risk_cohort


def readback_result_to_dict(result: ReadbackProcessResult) -> dict[str, Any]:
    """JSON-ready serialization for API/CLI responses."""
    return asdict(result)


class BackfillReadbackService:
    """Accepts late samples, attributes them to borrow-time versions, and decides ramp."""

    def __init__(
        self,
        state_dir: str | Path | None = None,
        *,
        monitor_service: DropoutBurnMonitorService | None = None,
        breaker_service: DropoffTripSwitchService | None = None,
        slots_service: ShelfMutexSlotsService | None = None,
        catalog_service: EbookExpCatalogService | None = None,
        assigner_service: ReaderFnvAssignerService | None = None,
        audit_service: EbookAbAuditService | None = None,
        policy: ReadbackPolicy | None = None,
        breaker_policy: BreakerPolicy | None = None,
        ledger: BackfillReadbackLedger | None = None,
    ) -> None:
        self.state_dir = resolve_writable_dir(state_dir) if state_dir is not None else resolve_writable_dir(None)
        self.ledger = ledger or BackfillReadbackLedger(self.state_dir / "backfill_readback.db")

        self.monitor = monitor_service or DropoutBurnMonitorService()
        self.breaker = breaker_service or DropoffTripSwitchService(breaker_policy or BreakerPolicy())
        self.slots = slots_service or ShelfMutexSlotsService()
        self.catalog = catalog_service or EbookExpCatalogService(self.state_dir / "ebook_catalog.db")
        self.assigner = assigner_service or ReaderFnvAssignerService()
        self.audit = audit_service or EbookAbAuditService(self.state_dir / "ebook_ab_audit.db")

        self._owns_catalog = catalog_service is None
        self._owns_audit = audit_service is None

        self.policy = policy or ReadbackPolicy(cooldown_windows=int(self.breaker.policy.cooldown_windows))

        self._locks_guard = threading.Lock()
        self._layer_locks: dict[str, threading.RLock] = {}

    # ------------------------------------------------------------------ infra
    def close(self) -> None:
        """Close the dedup ledger and any persistence stores this service owns."""
        self.ledger.close()
        if self._owns_catalog:
            self.catalog.close()
        if self._owns_audit:
            self.audit.close()

    def _layer_lock(self, layer_id: str) -> threading.RLock:
        with self._locks_guard:
            lock = self._layer_locks.get(layer_id)
            if lock is None:
                lock = threading.RLock()
                self._layer_locks[layer_id] = lock
            return lock

    def _active_snapshot(self, layer_id: str) -> SlotAllocationSnapshot | None:
        """Return the committed catalog snapshot and adopt it into the slot cache."""
        try:
            snapshot = self.catalog.get_active_snapshot(layer_id)
        except CatalogError:
            return None
        try:
            self.slots.get_snapshot(layer_id)
        except SlotAllocationError:
            self.slots.adopt_snapshot(snapshot)
        return snapshot

    def _control_variant_id(self, snapshot: SlotAllocationSnapshot | None, experiment_id: str) -> str:
        if snapshot is not None:
            for iv in snapshot.intervals:
                if iv.experiment_id == experiment_id:
                    return iv.control_variant_id
        return "control"

    def _interval_tripped(self, snapshot: SlotAllocationSnapshot | None, experiment_id: str) -> bool:
        if snapshot is None:
            return False
        return any(iv.experiment_id == experiment_id and iv.is_tripped_to_control for iv in snapshot.intervals)

    # ------------------------------------------------------------- public API
    def submit_dict(self, payload: Mapping[str, Any], default_layer_id: str) -> ReadbackProcessResult:
        """Parse a JSON payload and run the full ingest + decide + apply flow."""
        submission = parse_backfill_submission(payload, default_layer_id=default_layer_id)
        return self.process_submission(submission)

    def submit_backfill(
        self,
        submission_or_payload: BackfillSubmission | Mapping[str, Any],
        default_layer_id: str = "shelf_home_rec_v1",
    ) -> ReadbackProcessResult:
        """Accept either a typed :class:`BackfillSubmission` or a JSON-ready mapping."""
        if isinstance(submission_or_payload, BackfillSubmission):
            return self.process_submission(submission_or_payload)
        return self.submit_dict(submission_or_payload, default_layer_id)

    def ingest_backfill(self, submission: BackfillSubmission) -> ReadbackProcessResult:
        """Domain-language alias for :meth:`process_submission`."""
        return self.process_submission(submission)

    def restore_ramp(self, experiment_id: str, layer_id: str = "shelf_home_rec_v1", **kwargs: Any) -> ReadbackRampDecision:
        """Explicitly run the read-back ramp decision for one experiment."""
        return self.evaluate_readback(experiment_id, layer_id, **kwargs)

    def process_submission(self, submission: BackfillSubmission) -> ReadbackProcessResult:
        """Ingest a backfill batch idempotently and apply per-experiment ramp decisions."""
        layer_id = submission.layer_id
        with self._layer_lock(layer_id):
            batch_id = submission.batch_id or f"BATCH-{uuid.uuid4().hex[:12].upper()}"

            # Apply batch-level borrow-time version attribution before persistence
            # so the durable payload itself records the correct version.
            normalized_reports: list[BackfillReport] = []
            for report in submission.reports:
                version = report.effective_borrow_version(submission.source_catalog_version)
                cfg_hash = report.effective_borrow_hash(submission.source_config_hash)
                normalized = replace(
                    report,
                    borrow_catalog_version=version,
                    borrow_config_hash=cfg_hash,
                )
                normalized_reports.append(normalized)

            keyed = [(report, report.effective_report_key()) for report in normalized_reports]
            accepted_keys, duplicate_keys = self.ledger.ingest_batch(
                batch_id=batch_id,
                layer_id=layer_id,
                reports=keyed,
                submitted_at_ts=submission.submitted_at_ts,
                batch_payload={
                    "batch_id": batch_id,
                    "report_total": len(keyed),
                    "elapsed_cooldown_windows": submission.elapsed_cooldown_windows,
                    "source_catalog_version": submission.source_catalog_version,
                },
            )

            for pending in submission.pending_borrows:
                self.ledger.upsert_pending(layer_id, pending)

            resolved_keys: list[str] = []
            for report, key in keyed:
                resolved_keys.extend(self.ledger.resolve_pending_for_report(layer_id, report, key))

            ingest = BackfillIngestResult(
                batch_id=batch_id,
                layer_id=layer_id,
                submitted_total=len(keyed),
                accepted_count=len(accepted_keys),
                duplicate_count=len(duplicate_keys),
                report_keys=tuple(k for _, k in keyed),
                duplicate_keys=duplicate_keys,
                resolved_pending_keys=tuple(dict.fromkeys(resolved_keys)),
            )

            touched = {r.outcome.experiment_id for r in normalized_reports}
            touched.update(p.experiment_id for p in submission.pending_borrows)
            touched.update(submission.extra_pending_counts.keys())

            decisions: list[ReadbackRampDecision] = []
            propagation: dict[str, Any] = {"events": []}
            if submission.decide:
                for experiment_id in sorted(touched):
                    extra_pending = int(submission.extra_pending_counts.get(experiment_id, 0))
                    decision, events = self._decide_and_apply(
                        experiment_id=experiment_id,
                        layer_id=layer_id,
                        elapsed_windows=submission.elapsed_cooldown_windows,
                        extra_pending_count=extra_pending,
                        batch_id=batch_id,
                    )
                    decisions.append(decision)
                    propagation["events"].extend(events)

            return ReadbackProcessResult(
                ingest=ingest,
                decisions=tuple(decisions),
                propagation=propagation,
                state_dir=str(self.state_dir),
            )

    def evaluate_readback(
        self,
        experiment_id: str,
        layer_id: str = "shelf_home_rec_v1",
        *,
        elapsed_cooldown_windows: int = 0,
        extra_pending_count: int = 0,
        batch_id: str | None = None,
    ) -> ReadbackRampDecision:
        """Re-run the read-back decision over all durable unique backfill reports."""
        with self._layer_lock(layer_id):
            decision, _ = self._decide_and_apply(
                experiment_id=experiment_id,
                layer_id=layer_id,
                elapsed_windows=elapsed_cooldown_windows,
                extra_pending_count=extra_pending_count,
                batch_id=batch_id or "MANUAL_DECIDE",
            )
            return decision

    def get_routing_conclusion(self, layer_id: str, experiment_id: str) -> RoutingConclusion | None:
        """Return the latest persisted routing conclusion for an experiment."""
        with self._layer_lock(layer_id):
            head = self.ledger.get_routing_head(layer_id, experiment_id)
            if head is None:
                return None
            return RoutingConclusion(
                layer_id=layer_id,
                experiment_id=experiment_id,
                breaker_state=str(head["breaker_state"]),
                routed_to_control=bool(head["routed_to_control"]),
                catalog_version=int(head["catalog_version"]),
                config_hash=str(head["config_hash"]),
                evaluation_digest=str(head["evaluation_digest"]),
                action=str(head["action"]),
                reason_code=str(head["reason_code"]),
            )

    def route_readers(
        self,
        requests: Sequence[ReaderAssignmentRequest],
        layer_id: str = "shelf_home_rec_v1",
    ) -> tuple[tuple[Any, ...], Any, dict[str, RoutingConclusion]]:
        """Assign readers using the authoritative committed snapshot under the lock.

        The snapshot is the same one published by the most recent serialized
        backfill/restore critical section, so every returned decision carries the
        breaker conclusion that corresponds to the latest dropout evaluation.
        """
        with self._layer_lock(layer_id):
            snapshot = self._active_snapshot(layer_id)
            if snapshot is None:
                raise BackfillReadbackError(
                    ERR_READBACK_STATE,
                    f"No committed slot snapshot for layer {layer_id}; allocate/trip first",
                )
            key = CacheInvalidationKey(snapshot.catalog_version, snapshot.config_hash)
            decisions, dispersion = self.assigner.assign_batch(requests, snapshot, require_active_key=key)
            heads: dict[str, RoutingConclusion] = {}
            for iv in snapshot.intervals:
                head = self.ledger.get_routing_head(layer_id, iv.experiment_id)
                if head is not None:
                    heads[iv.experiment_id] = RoutingConclusion(
                        layer_id=layer_id,
                        experiment_id=iv.experiment_id,
                        breaker_state=str(head["breaker_state"]),
                        routed_to_control=bool(head["routed_to_control"]),
                        catalog_version=int(head["catalog_version"]),
                        config_hash=str(head["config_hash"]),
                        evaluation_digest=str(head["evaluation_digest"]),
                        action=str(head["action"]),
                        reason_code=str(head["reason_code"]),
                    )
            return decisions, dispersion, heads

    def state_overview(self, layer_id: str) -> dict[str, Any]:
        """Return ledger stats, pending rows, decisions, and routing heads."""
        with self._layer_lock(layer_id):
            return {
                "stats": self.ledger.stats(layer_id),
                "pending": self.ledger.list_unresolved_pending(layer_id),
                "decisions": self.ledger.list_decisions(layer_id),
                "routing_heads": self.ledger.list_routing_heads(layer_id),
                "breaker_states": {
                    state.experiment_id: asdict(state)
                    for state in self.breaker.list_states(layer_id)
                },
            }

    # ------------------------------------------------------------- core decide
    def _evaluate_cohorts(
        self,
        experiment_id: str,
        layer_id: str,
        current_key: CacheInvalidationKey,
    ) -> tuple[list[tuple[int | None, Any]], list[Any], tuple[str, ...]]:
        """Group durable unique reports by borrow-time version and evaluate each."""
        reports = self.ledger.list_reports(layer_id, experiment_id)
        groups: dict[int | None, list[BackfillReport]] = {}
        for report in reports:
            version = report.borrow_catalog_version
            groups.setdefault(version, []).append(report)

        cohorts: list[tuple[int | None, Any]] = []
        cohort_reports: list[Any] = []
        diagnostics: list[str] = []
        for version in sorted(groups.keys(), key=lambda v: (v is None, v if v is not None else 0)):
            group = groups[version]
            attributed_version = version if version is not None else current_key.catalog_version
            cfg_hash = next((r.borrow_config_hash for r in group if r.borrow_config_hash), None)
            cohort_key = CacheInvalidationKey(
                catalog_version=attributed_version,
                config_hash=cfg_hash or f"BACKFILL-V{attributed_version}",
            )
            report = self.monitor.evaluate_versioned_cohort(
                experiment_id=experiment_id,
                records=[r.outcome for r in group],
                borrow_key=cohort_key,
            )
            cohorts.append((version, report))
            cohort_reports.append(report)
        all_keys = tuple(r.effective_report_key() for r in reports)
        if len(groups) > 1:
            diagnostics.append("BACKFILL_MULTI_VERSION_COHORTS")
        return cohorts, cohort_reports, all_keys

    def _decide_and_apply(
        self,
        *,
        experiment_id: str,
        layer_id: str,
        elapsed_windows: int,
        extra_pending_count: int,
        batch_id: str,
    ) -> tuple[ReadbackRampDecision, list[dict[str, Any]]]:
        lock = self._layer_lock(layer_id)
        # Caller already holds the layer lock in process_submission; RLock makes
        # re-entry from evaluate_readback safe.
        assert lock is not None

        snapshot = self._active_snapshot(layer_id)
        if snapshot is not None:
            current_key = CacheInvalidationKey(snapshot.catalog_version, snapshot.config_hash)
        else:
            current_key = CacheInvalidationKey(1, "backfill-ad-hoc")
        current_tripped = self._interval_tripped(snapshot, experiment_id)
        control_variant_id = self._control_variant_id(snapshot, experiment_id)

        cohorts, cohort_reports, all_report_keys = self._evaluate_cohorts(experiment_id, layer_id, current_key)
        digest = evaluation_digest(cohort_reports, all_report_keys) if cohort_reports else canonical_empty_digest(experiment_id)
        risk = choose_risk_cohort(cohorts, self.breaker.policy)

        # Initialize / synchronize the breaker state, then credit cooldown windows
        # that already elapsed while slow reads were outstanding.
        prior_state = self.breaker.get_or_init_state(experiment_id, layer_id, current_key)
        previous_state_name = prior_state.state
        if elapsed_windows > 0:
            self.breaker.credit_elapsed_windows(experiment_id, elapsed_windows)
        state_for_evidence = self.breaker.get_state(experiment_id) or prior_state

        # Advance the state machine with the risk-dominant cohort when risky,
        # otherwise with the largest clean cohort (the read-back evaluation
        # window itself supplies the clean evidence for hysteresis).
        breaker_result: TripEvaluationResult | None = None
        evidence_report = None
        if risk is not None:
            evidence_report = risk[1]
        elif cohort_reports:
            evidence_report = max(
                cohort_reports,
                key=lambda r: r.control_metrics.borrow_count + r.treatment_metrics.borrow_count,
            )
        if evidence_report is not None:
            breaker_result = self.breaker.evaluate(
                layer_id=layer_id,
                dropout_report=evidence_report,
                srm_result=None,
                active_key=current_key,
            )
            breaker_state = breaker_result.window_state
        else:
            breaker_state = state_for_evidence

        pending_total_registered, pending_unresolved = self.ledger.pending_counts(layer_id, experiment_id)
        pending_remaining = pending_unresolved + max(0, extra_pending_count)
        pending_total = pending_total_registered + max(0, extra_pending_count)

        plan = decide_readback_plan(
            cohorts=cohorts,
            breaker_state=breaker_state,
            pending_remaining=pending_remaining,
            current_snapshot_tripped=current_tripped,
            policy=self.policy,
            breaker_policy=self.breaker.policy,
        )

        events: list[dict[str, Any]] = []
        stamp = utc_now_iso()

        # Apply the plan to the authoritative routing plane.
        if plan.action == ACTION_RESTORE_SPLIT:
            routing = self._apply_restore(
                experiment_id=experiment_id,
                layer_id=layer_id,
                current_key=current_key,
                breaker_state_name=STATE_CLOSED,
                digest=digest,
                reason_code=plan.reason_code,
                stamp=stamp,
                events=events,
            )
            effective_breaker_state = STATE_CLOSED
            cooldown_remaining = 0
        elif plan.action == ACTION_KEEP_BACKFILL_RISK:
            routing, effective_breaker_state, cooldown_remaining = self._apply_backfill_risk(
                experiment_id=experiment_id,
                layer_id=layer_id,
                current_key=current_key,
                snapshot=snapshot,
                current_tripped=current_tripped,
                control_variant_id=control_variant_id,
                risk=risk,
                breaker_result=breaker_result,
                digest=digest,
                reason_code=plan.reason_code,
                stamp=stamp,
                events=events,
            )
        elif plan.action == ACTION_ALREADY_OPEN:
            self.breaker.bind_active_key(experiment_id, current_key, layer_id)
            routing = RoutingConclusion(
                layer_id=layer_id,
                experiment_id=experiment_id,
                breaker_state=STATE_CLOSED,
                routed_to_control=False,
                catalog_version=current_key.catalog_version,
                config_hash=current_key.config_hash,
                evaluation_digest=digest,
                action=plan.action,
                reason_code=plan.reason_code,
            )
            effective_breaker_state = STATE_CLOSED
            cooldown_remaining = 0
            events.append({"type": "already_routing_split", "catalog_version": current_key.catalog_version})
        else:
            routing, effective_breaker_state, cooldown_remaining = self._apply_hold(
                experiment_id=experiment_id,
                layer_id=layer_id,
                current_key=current_key,
                snapshot=snapshot,
                current_tripped=current_tripped,
                control_variant_id=control_variant_id,
                plan_action=plan.action,
                reason_code=plan.reason_code,
                breaker_state=breaker_state,
                digest=digest,
                stamp=stamp,
                events=events,
            )

        detail = {
            "batch_id": batch_id,
            "plan_diagnostics": list(plan.diagnostics),
            "cohort_versions": [v for v, _ in cohorts],
            "cohort_summaries": [
                {
                    "borrow_catalog_version": r.catalog_version,
                    "breach_detected": r.breach_detected,
                    "cuped_lift": r.cuped_lift,
                    "z_score": r.z_score,
                    "treatment_borrows": r.treatment_metrics.borrow_count,
                    "control_borrows": r.control_metrics.borrow_count,
                    "treatment_status": r.treatment_metrics.bucket_status,
                }
                for _, r in cohorts
            ],
            "unique_report_count": len(all_report_keys),
            "pending_total": pending_total,
            "pending_remaining": pending_remaining,
            "elapsed_cooldown_windows": elapsed_windows,
            "previous_breaker_state": previous_state_name,
            "evaluated_breaker_state": breaker_state.state,
            "breaker_transition": asdict(breaker_result) if breaker_result is not None else None,
            "propagation_events": events,
        }
        decision_id = self.ledger.record_decision_and_head(
            layer_id=layer_id,
            experiment_id=experiment_id,
            action=plan.action,
            reason_code=plan.reason_code,
            breaker_state=effective_breaker_state,
            cooldown_remaining=cooldown_remaining,
            pending_remaining=pending_remaining,
            catalog_version=routing.catalog_version,
            config_hash=routing.config_hash,
            evaluation_digest=digest,
            detail=detail,
            routed_to_control=routing.routed_to_control,
            decided_at_utc=stamp,
        )

        decision = ReadbackRampDecision(
            experiment_id=experiment_id,
            layer_id=layer_id,
            action=plan.action,
            reason_code=plan.reason_code,
            previous_breaker_state=previous_state_name,
            breaker_state=effective_breaker_state,
            cooldown_remaining=cooldown_remaining,
            pending_total=pending_total,
            pending_remaining=pending_remaining,
            unique_report_count=len(all_report_keys),
            cohort_versions=tuple(v for v, _ in cohorts),
            cohort_report_count=len(cohorts),
            backfill_breach=plan.backfill_breach,
            risk_trip_reason=plan.risk_trip_reason,
            evaluation_digest=digest,
            routing=routing,
            decision_id=decision_id,
            decided_at_utc=stamp,
            diagnostics=plan.diagnostics,
        )
        return decision, events

    # ------------------------------------------------------------- apply paths
    def _publish_snapshot_propagation(
        self,
        snapshot: SlotAllocationSnapshot,
        reason: str,
        expected_prior_version: int,
        *,
        record_voucher: Any | None = None,
    ) -> dict[str, Any]:
        record, event = self.catalog.publish_snapshot(
            snapshot=snapshot,
            reason=reason,
            expected_prior_version=expected_prior_version,
        )
        self.audit.record_snapshot(snapshot)
        if record_voucher is not None:
            self.audit.record_trip_voucher(record_voucher)
        assigner_invalidated = self.assigner.sync_snapshot_key(snapshot)
        # Sync every experiment's monitor cache to the published composite key.
        monitor_map: dict[str, bool] = {}
        for iv in snapshot.intervals:
            monitor_map[iv.experiment_id] = self.monitor.sync_version(
                iv.experiment_id,
                CacheInvalidationKey(snapshot.catalog_version, snapshot.config_hash),
            )
        return {
            "type": "snapshot_published",
            "reason": reason,
            "catalog_version": snapshot.catalog_version,
            "config_hash": snapshot.config_hash,
            "catalog_record": asdict(record),
            "invalidation_event": asdict(event),
            "assigner_cache_invalidated": assigner_invalidated,
            "monitor_invalidations": monitor_map,
            "voucher_id": getattr(record_voucher, "voucher_id", None),
        }

    def _apply_restore(
        self,
        *,
        experiment_id: str,
        layer_id: str,
        current_key: CacheInvalidationKey,
        breaker_state_name: str,
        digest: str,
        reason_code: str,
        stamp: str,
        events: list[dict[str, Any]],
    ) -> RoutingConclusion:
        head_version = self.catalog.get_active_version(layer_id)
        new_version = max(head_version + 1, current_key.catalog_version + 1)
        restored = self.slots.restore_experiment_split(layer_id, {experiment_id}, new_catalog_version=new_version)
        event = self._publish_snapshot_propagation(
            restored,
            reason=f"readback_restore:{experiment_id}",
            expected_prior_version=head_version,
        )
        events.append(event)
        self.breaker.bind_active_key(
            experiment_id,
            CacheInvalidationKey(restored.catalog_version, restored.config_hash),
            layer_id,
        )
        return RoutingConclusion(
            layer_id=layer_id,
            experiment_id=experiment_id,
            breaker_state=STATE_CLOSED,
            routed_to_control=False,
            catalog_version=restored.catalog_version,
            config_hash=restored.config_hash,
            evaluation_digest=digest,
            action=ACTION_RESTORE_SPLIT,
            reason_code=reason_code,
        )

    def _apply_backfill_risk(
        self,
        *,
        experiment_id: str,
        layer_id: str,
        current_key: CacheInvalidationKey,
        snapshot: SlotAllocationSnapshot | None,
        current_tripped: bool,
        control_variant_id: str,
        risk: tuple[int | None, Any, str] | None,
        breaker_result: TripEvaluationResult | None,
        digest: str,
        reason_code: str,
        stamp: str,
        events: list[dict[str, Any]],
    ) -> tuple[RoutingConclusion, str, int]:
        # Fast path: the state machine already kept the experiment TRIPPED and the
        # committed snapshot already routes it to control at the current head key.
        if (
            breaker_result is not None
            and breaker_result.current_state == STATE_TRIPPED_CONTROL
            and current_tripped
            and snapshot is not None
        ):
            self.breaker.bind_active_key(experiment_id, current_key, layer_id)
            events.append(
                {
                    "type": "backfill_risk_held_tripped",
                    "trip_reason": risk[2] if risk else TRIP_REASON_BACKFILL_LATE_BREACH,
                    "catalog_version": current_key.catalog_version,
                    "config_hash": current_key.config_hash,
                }
            )
            return (
                RoutingConclusion(
                    layer_id=layer_id,
                    experiment_id=experiment_id,
                    breaker_state=STATE_TRIPPED_CONTROL,
                    routed_to_control=True,
                    catalog_version=current_key.catalog_version,
                    config_hash=current_key.config_hash,
                    evaluation_digest=digest,
                    action=ACTION_KEEP_BACKFILL_RISK,
                    reason_code=reason_code,
                ),
                STATE_TRIPPED_CONTROL,
                int(self.breaker.get_state(experiment_id).cooldown_remaining if self.breaker.get_state(experiment_id) else 0),
            )

        # Slow path: late risk arrived after cooldown had closed/warned, or the
        # routing flag is missing -> force a fresh evidence-backed trip, publish
        # the tripped snapshot and voucher, and bind the exact routing key.
        risk_report = risk[1] if risk is not None else None
        risk_reason = risk[2] if risk is not None else TRIP_REASON_BACKFILL_LATE_BREACH
        force = self.breaker.force_trip_to_control(
            experiment_id=experiment_id,
            layer_id=layer_id,
            control_variant_id=control_variant_id,
            active_key=current_key,
            reason=risk_reason,
            cuped_lift=float(getattr(risk_report, "cuped_lift", 0.0) or 0.0),
            z_score=float(getattr(risk_report, "z_score", 0.0) or 0.0),
        )
        head_version = self.catalog.get_active_version(layer_id)
        new_version = max(head_version + 1, force.next_catalog_version)
        tripped = self.slots.apply_breaker_trip(layer_id, {experiment_id}, new_catalog_version=new_version)
        event = self._publish_snapshot_propagation(
            tripped,
            reason=f"readback_backfill_trip:{experiment_id}",
            expected_prior_version=head_version,
            record_voucher=force.voucher,
        )
        events.append(event)
        bound_key = CacheInvalidationKey(tripped.catalog_version, tripped.config_hash)
        self.breaker.bind_active_key(experiment_id, bound_key, layer_id)
        return (
            RoutingConclusion(
                layer_id=layer_id,
                experiment_id=experiment_id,
                breaker_state=STATE_TRIPPED_CONTROL,
                routed_to_control=True,
                catalog_version=tripped.catalog_version,
                config_hash=tripped.config_hash,
                evaluation_digest=digest,
                action=ACTION_KEEP_BACKFILL_RISK,
                reason_code=reason_code,
            ),
            STATE_TRIPPED_CONTROL,
            int(force.window_state.cooldown_remaining),
        )

    def _apply_hold(
        self,
        *,
        experiment_id: str,
        layer_id: str,
        current_key: CacheInvalidationKey,
        snapshot: SlotAllocationSnapshot | None,
        current_tripped: bool,
        control_variant_id: str,
        plan_action: str,
        reason_code: str,
        breaker_state: Any,
        digest: str,
        stamp: str,
        events: list[dict[str, Any]],
    ) -> tuple[RoutingConclusion, str, int]:
        if current_tripped and snapshot is not None:
            # The committed tripped snapshot remains the routing conclusion; bind
            # the breaker view to that exact key.  The decision record carries the
            # evaluated breaker cooldown state and the pending/cooldown reason.
            self.breaker.bind_active_key(experiment_id, current_key, layer_id)
            events.append(
                {
                    "type": "hold_routing_control",
                    "plan_action": plan_action,
                    "catalog_version": current_key.catalog_version,
                    "config_hash": current_key.config_hash,
                    "breaker_cooldown_remaining": getattr(breaker_state, "cooldown_remaining", 0),
                }
            )
            return (
                RoutingConclusion(
                    layer_id=layer_id,
                    experiment_id=experiment_id,
                    breaker_state=STATE_TRIPPED_CONTROL,
                    routed_to_control=True,
                    catalog_version=current_key.catalog_version,
                    config_hash=current_key.config_hash,
                    evaluation_digest=digest,
                    action=plan_action,
                    reason_code=reason_code,
                ),
                STATE_TRIPPED_CONTROL,
                int(getattr(breaker_state, "cooldown_remaining", 0) or 0),
            )

        # No tripped snapshot to hold against: publish an evidence-neutral trip so
        # routing safely defaults to control until a later clean read-back.
        force = self.breaker.force_trip_to_control(
            experiment_id=experiment_id,
            layer_id=layer_id,
            control_variant_id=control_variant_id,
            active_key=current_key,
            reason=TRIP_REASON_BACKFILL_LATE_BREACH,
        )
        head_version = self.catalog.get_active_version(layer_id)
        new_version = max(head_version + 1, force.next_catalog_version)
        tripped = self.slots.apply_breaker_trip(layer_id, {experiment_id}, new_catalog_version=new_version)
        event = self._publish_snapshot_propagation(
            tripped,
            reason=f"readback_hold_trip:{experiment_id}",
            expected_prior_version=head_version,
            record_voucher=force.voucher,
        )
        events.append(event)
        self.breaker.bind_active_key(
            experiment_id,
            CacheInvalidationKey(tripped.catalog_version, tripped.config_hash),
            layer_id,
        )
        return (
            RoutingConclusion(
                layer_id=layer_id,
                experiment_id=experiment_id,
                breaker_state=STATE_TRIPPED_CONTROL,
                routed_to_control=True,
                catalog_version=tripped.catalog_version,
                config_hash=tripped.config_hash,
                evaluation_digest=digest,
                action=plan_action,
                reason_code=reason_code,
            ),
            STATE_TRIPPED_CONTROL,
            int(force.window_state.cooldown_remaining),
        )


def canonical_empty_digest(experiment_id: str) -> str:
    from ebook_ab_breaker.core.ebook_wal import canonical_config_hash

    return canonical_config_hash({"experiment_id": experiment_id, "cohorts": [], "report_keys": []})
