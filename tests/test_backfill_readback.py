"""Tests for late-backfill ingestion, borrow-time version attribution, read-back
ramp decisioning, durable retry dedup, and concurrent conclusion consistency."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from ebook_ab_breaker.backfill_readback import (
    ACTION_ALREADY_OPEN,
    ACTION_DEFER_PENDING,
    ACTION_HOLD_COOLDOWN,
    ACTION_KEEP_BACKFILL_RISK,
    ACTION_RESTORE_SPLIT,
    BackfillReadbackService,
    BackfillReport,
    BackfillSubmission,
    PendingBorrow,
    ReadbackPolicy,
    parse_backfill_submission,
)
from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey
from ebook_ab_breaker.dropoff_trip_switch import (
    STATE_CLOSED,
    STATE_TRIPPED_CONTROL,
    BreakerPolicy,
    DropoffTripSwitchService,
    credit_elapsed_cooldown,
    initial_breaker_state,
)
from ebook_ab_breaker.dropout_burn_monitor import DropoutBurnMonitorService
from ebook_ab_breaker.pipeline import EbookAbPipeline, parse_borrow_outcomes
from ebook_ab_breaker.reader_fnv_assigner import ReaderAssignmentRequest
from ebook_ab_breaker.server import create_server

LAYER = "layer_readback_test"
EXP = "exp_readback"
CTRL = "ctrl"
TREAT = "treat"


def outcome_records(
    exp: str = EXP,
    *,
    n_ctrl: int = 30,
    n_treat: int = 30,
    dropout_ctrl: int = 4,
    dropout_treat: int = 3,
    version: int | None = 1,
    id_prefix: str = "b",
    exposure_ts: int = 1000,
) -> list[dict]:
    """Build deterministic borrow outcome dicts with stable borrow identities."""
    records: list[dict] = []
    for i in range(n_ctrl):
        records.append(
            {
                "reader_id": f"{id_prefix}_c_reader_{exp}_{i}",
                "experiment_id": exp,
                "variant_id": CTRL,
                "is_control": True,
                "exposure_ts": exposure_ts,
                "borrowed": True,
                "chapter1_dropout": i < dropout_ctrl,
                "history_events": [{"event_ts": exposure_ts - 100, "chapter_completion_rate": 0.72}],
                "borrow_id": f"{id_prefix}:borrow:{exp}:c:{i}",
                "borrow_catalog_version": version,
            }
        )
    for i in range(n_treat):
        records.append(
            {
                "reader_id": f"{id_prefix}_t_reader_{exp}_{i}",
                "experiment_id": exp,
                "variant_id": TREAT,
                "is_control": False,
                "exposure_ts": exposure_ts,
                "borrowed": True,
                "chapter1_dropout": i < dropout_treat,
                "history_events": [{"event_ts": exposure_ts - 100, "chapter_completion_rate": 0.72}],
                "borrow_id": f"{id_prefix}:borrow:{exp}:t:{i}",
                "borrow_catalog_version": version,
            }
        )
    return records


def severe_initial_records(exp: str = EXP) -> list[dict]:
    """Severe treatment dropout (29/30) that immediately trips the breaker."""
    return outcome_records(exp, dropout_ctrl=4, dropout_treat=29, id_prefix="initial")


def build_trip_payload(*experiments: tuple[str, list[dict]] | None) -> dict:
    exps = list(experiments) or [(EXP, severe_initial_records(EXP))]
    experiment_defs = []
    outcomes: list[dict] = []
    for exp_id, recs in exps:
        experiment_defs.append(
            {
                "experiment_id": exp_id,
                "layer_id": LAYER,
                "traffic_ratio": 1.0 if len(exps) == 1 else 0.5,
                "variants": [
                    {"variant_id": CTRL, "weight": 0.5, "is_control": True},
                    {"variant_id": TREAT, "weight": 0.5, "is_control": False},
                ],
            }
        )
        outcomes.extend(recs)
    return {
        "layer_id": LAYER,
        "total_slots": 10000,
        "hash_salt": "salt_readback_test",
        "experiments": experiment_defs,
        "targeting_rules": [],
        "borrow_outcomes": outcomes,
        "reader_requests": [
            {"reader_id": f"route_reader_{i}", "layer_id": LAYER} for i in range(120)
        ],
    }


def backfill_payload(records: list[dict], **kwargs) -> dict:
    payload = {"layer_id": LAYER, "batch_id": kwargs.pop("batch_id", "BF-TEST"), "reports": records}
    payload.update(kwargs)
    return payload


class TestCooldownCreditPure(unittest.TestCase):
    """The cooldown credit helper counts already-elapsed windows exactly once."""

    def test_credit_decrements_hysteresis_and_recovers(self) -> None:
        state = initial_breaker_state(EXP, LAYER, 2, "h-trip")
        from ebook_ab_breaker.dropoff_trip_switch.contracts import STATE_TRIPPED_CONTROL, TRIP_REASON_SEVERE_DROPOUT_LIFT

        tripped = state.__class__(
            experiment_id=EXP,
            layer_id=LAYER,
            state=STATE_TRIPPED_CONTROL,
            consecutive_breaches=1,
            cooldown_remaining=3,
            last_trip_reason=TRIP_REASON_SEVERE_DROPOUT_LIFT,
            catalog_version=2,
            config_hash="h-trip",
        )
        credited_one = credit_elapsed_cooldown(tripped, 1)
        self.assertEqual(credited_one.state, STATE_TRIPPED_CONTROL)
        self.assertEqual(credited_one.cooldown_remaining, 2)
        credited_all = credit_elapsed_cooldown(tripped, 3)
        self.assertEqual(credited_all.state, STATE_CLOSED)
        self.assertEqual(credited_all.cooldown_remaining, 0)
        self.assertEqual(credited_all.last_trip_reason, "NONE")
        # Crediting on a CLOSED state is a no-op.
        self.assertIs(credit_elapsed_cooldown(credited_all, 5), credited_all)


class TestBackfillReadbackFlow(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmp.name
        self.pipe = EbookAbPipeline(state_dir=self.tmpdir)
        trip_res = self.pipe.run_scenario(build_trip_payload())
        self.assertEqual(
            trip_res["trip_results"][EXP]["current_state"],
            STATE_TRIPPED_CONTROL,
            msg=json.dumps(trip_res["trip_results"][EXP], ensure_ascii=False)[:800],
        )
        self.assertEqual(trip_res["effective_snapshot"]["catalog_version"], 2)

    def tearDown(self) -> None:
        self.pipe.close()
        self._tmp.cleanup()

    def _route(self, n: int = 120):
        reqs = [ReaderAssignmentRequest(reader_id=f"route_reader_{i}", layer_id=LAYER) for i in range(n)]
        decisions, _disp, heads = self.pipe.backfill_service.route_readers(reqs, LAYER)
        return decisions, heads

    def test_clean_old_version_backfill_with_elapsed_cooldown_restores_split(self) -> None:
        """Late clean samples attributed to borrow-time v1 + elapsed cooldown -> restore v3."""
        # The monitor must accept an old-version key after the upgrade without stale errors.
        old_key = CacheInvalidationKey(1, "pre-upgrade-hash")
        cohort = self.pipe.monitor_service.evaluate_versioned_cohort(
            EXP, parse_borrow_outcomes(outcome_records()), old_key
        )
        self.assertEqual(cohort.catalog_version, 1)
        self.assertFalse(cohort.breach_detected)

        payload = backfill_payload(
            outcome_records(id_prefix="clean"),
            batch_id="BF-CLEAN-1",
            elapsed_cooldown_windows=3,
        )
        result = self.pipe.submit_backfill(payload)
        self.assertEqual(result["ingest"]["accepted_count"], 60)
        self.assertEqual(result["ingest"]["duplicate_count"], 0)

        decision = result["decisions"][0]
        self.assertEqual(decision["action"], ACTION_RESTORE_SPLIT)
        self.assertFalse(decision["backfill_breach"])
        self.assertEqual(tuple(decision["cohort_versions"]), (1,))
        self.assertEqual(decision["routing"]["catalog_version"], 3)
        self.assertFalse(decision["routing"]["routed_to_control"])

        snap = self.pipe.catalog_service.get_active_snapshot(LAYER)
        interval = next(iv for iv in snap.intervals if iv.experiment_id == EXP)
        self.assertEqual(snap.catalog_version, 3)
        self.assertFalse(interval.is_tripped_to_control)

        decisions, heads = self._route()
        self.assertEqual(heads[EXP].action, ACTION_RESTORE_SPLIT)
        self.assertEqual(heads[EXP].catalog_version, 3)
        self.assertFalse(heads[EXP].routed_to_control)
        reasons = {d.routing_reason for d in decisions if d.experiment_id == EXP}
        self.assertNotIn("BREAKER_TRIPPED_TO_CONTROL", reasons)
        variants = {d.variant_id for d in decisions if d.experiment_id == EXP}
        self.assertIn(TREAT, variants)  # FNV traffic now reaches the treatment variant again
        self.assertTrue(self.pipe.audit_service.verify_integrity().valid)

    def test_old_version_backfill_risk_keeps_experiment_stopped(self) -> None:
        """Bad old-version cohort overrides elapsed cooldown: experiment stays on control."""
        payload = backfill_payload(
            outcome_records(dropout_ctrl=3, dropout_treat=28, id_prefix="risk"),
            batch_id="BF-RISK-1",
            elapsed_cooldown_windows=3,  # even fully elapsed cooldown cannot override revealed risk
        )
        result = self.pipe.submit_backfill(payload)
        decision = result["decisions"][0]
        self.assertEqual(decision["action"], ACTION_KEEP_BACKFILL_RISK)
        self.assertTrue(decision["backfill_breach"])
        self.assertIsNotNone(decision["risk_trip_reason"])
        self.assertTrue(decision["routing"]["routed_to_control"])
        # Already tripped at v2: the risk re-confirmation holds the same routing key.
        self.assertEqual(decision["routing"]["catalog_version"], 2)

        snap = self.pipe.catalog_service.get_active_snapshot(LAYER)
        interval = next(iv for iv in snap.intervals if iv.experiment_id == EXP)
        self.assertEqual(snap.catalog_version, 2)
        self.assertTrue(interval.is_tripped_to_control)

        decisions, heads = self._route()
        self.assertTrue(heads[EXP].routed_to_control)
        for d in decisions:
            if d.experiment_id == EXP:
                self.assertEqual(d.routing_reason, "BREAKER_TRIPPED_TO_CONTROL")
                self.assertEqual(d.variant_id, CTRL)
                self.assertEqual(d.catalog_version, 2)
        self.assertTrue(self.pipe.audit_service.verify_integrity().valid)

    def test_partial_cooldown_hold_then_credit_completes_restore(self) -> None:
        """Elapsed windows count incrementally; a remaining window holds the ramp."""
        payload = backfill_payload(
            outcome_records(id_prefix="cool"),
            batch_id="BF-COOL-1",
            elapsed_cooldown_windows=1,
        )
        first = self.pipe.submit_backfill(payload)["decisions"][0]
        self.assertEqual(first["action"], ACTION_HOLD_COOLDOWN)
        self.assertTrue(first["routing"]["routed_to_control"])
        self.assertEqual(first["routing"]["catalog_version"], 2)
        self.assertGreaterEqual(first["cooldown_remaining"], 1)

        second = self.pipe.evaluate_readback(EXP, LAYER, elapsed_cooldown_windows=2)
        self.assertEqual(second["action"], ACTION_RESTORE_SPLIT)
        self.assertEqual(second["routing"]["catalog_version"], 3)
        snap = self.pipe.catalog_service.get_active_snapshot(LAYER)
        self.assertFalse(next(iv for iv in snap.intervals if iv.experiment_id == EXP).is_tripped_to_control)

    def test_pending_slow_reads_defer_and_final_reports_restore(self) -> None:
        """Outstanding slow-read borrows defer full restore; their reports then release it."""
        pending = [
            {"pending_key": f"slow-key-{i}", "experiment_id": EXP, "borrow_id": f"slow-borrow-{i}"}
            for i in range(2)
        ]
        payload = backfill_payload(
            outcome_records(dropout_ctrl=3, dropout_treat=2, id_prefix="pending-clean"),
            batch_id="BF-PENDING-1",
            elapsed_cooldown_windows=3,
            pending_borrows=pending,
        )
        first = self.pipe.submit_backfill(payload)
        d1 = first["decisions"][0]
        self.assertEqual(d1["action"], ACTION_DEFER_PENDING)
        self.assertEqual(d1["pending_remaining"], 2)
        self.assertTrue(d1["routing"]["routed_to_control"])
        self.assertEqual(d1["routing"]["catalog_version"], 2)  # original tripped snapshot retained

        decisions, _heads = self._route()
        self.assertTrue(all(d.routing_reason == "BREAKER_TRIPPED_TO_CONTROL" for d in decisions if d.experiment_id == EXP))

        # The two slow readers finally report, keyed by the same borrow ids.
        slow_reports = [
            {
                "reader_id": f"slow_reader_{i}",
                "experiment_id": EXP,
                "variant_id": TREAT,
                "is_control": False,
                "exposure_ts": 1300,
                "borrowed": True,
                "chapter1_dropout": False,
                "history_events": [{"event_ts": 1200, "chapter_completion_rate": 0.8}],
                "borrow_id": f"slow-borrow-{i}",
                "borrow_catalog_version": 1,
            }
            for i in range(2)
        ]
        done = self.pipe.submit_backfill(
            backfill_payload(slow_reports, batch_id="BF-SLOW-DONE", elapsed_cooldown_windows=0)
        )
        d2 = done["decisions"][0]
        self.assertEqual(d2["action"], ACTION_RESTORE_SPLIT)
        self.assertEqual(d2["pending_remaining"], 0)
        self.assertEqual(d2["routing"]["catalog_version"], 3)
        unresolved = self.pipe.backfill_service.ledger.count_unresolved_pending(LAYER, EXP)
        self.assertEqual(unresolved, 0)
        resolved = done["ingest"]["resolved_pending_keys"]
        self.assertEqual(set(resolved), {"slow-key-0", "slow-key-1"})

    def test_retry_report_dedup_in_process_and_after_restart(self) -> None:
        """Same borrow retried any number of times counts once; SQLite keeps it across restart."""
        records = outcome_records(n_ctrl=12, n_treat=12, id_prefix="dedup")
        payload = backfill_payload(records, batch_id="BF-DEDUP")
        r1 = self.pipe.submit_backfill(payload)
        self.assertEqual(r1["ingest"]["accepted_count"], 24)
        r2 = self.pipe.submit_backfill(payload)
        self.assertEqual(r2["ingest"]["accepted_count"], 0)
        self.assertEqual(r2["ingest"]["duplicate_count"], 24)
        r3 = self.pipe.submit_backfill(payload)
        self.assertEqual(r3["ingest"]["duplicate_count"], 24)

        ledger = self.pipe.backfill_service.ledger
        self.assertEqual(ledger.count_reports(LAYER, EXP), 24)
        self.assertEqual(ledger.duplicate_total(LAYER), 48)  # two retries x 24

        # Restart the whole pipeline against the same state directory.
        self.pipe.close()
        self.pipe = EbookAbPipeline(state_dir=self.tmpdir)
        r4 = self.pipe.submit_backfill(payload)
        self.assertEqual(r4["ingest"]["accepted_count"], 0)
        self.assertEqual(r4["ingest"]["duplicate_count"], 24)
        self.assertEqual(self.pipe.backfill_service.ledger.count_reports(LAYER, EXP), 24)
        decision = self.pipe.evaluate_readback(EXP, LAYER)
        self.assertEqual(decision["unique_report_count"], 24)

        # Reports without explicit borrow_id collapse via deterministic identity fingerprint.
        fp_records = [
            {
                "reader_id": "fp_reader_1", "experiment_id": EXP, "variant_id": CTRL,
                "is_control": True, "exposure_ts": 2000, "borrowed": True,
                "chapter1_dropout": False, "history_events": [],
            },
            {
                "reader_id": "fp_reader_1", "experiment_id": EXP, "variant_id": CTRL,
                "is_control": True, "exposure_ts": 2000, "borrowed": True,
                "chapter1_dropout": False, "history_events": [],
            },
        ]
        fp_res = self.pipe.submit_backfill(backfill_payload(fp_records, batch_id="BF-FP"))
        self.assertEqual(fp_res["ingest"]["accepted_count"], 1)
        self.assertEqual(fp_res["ingest"]["duplicate_count"], 1)


class TestPerExperimentSeparation(unittest.TestCase):
    """Each experiment group is evaluated and decided independently in one snapshot."""

    def test_clean_exp_restores_while_risky_exp_stays_tripped(self) -> None:
        tmp = tempfile.mkdtemp(prefix="bb_groups_")
        pipe = EbookAbPipeline(state_dir=tmp)
        try:
            exp_a = "exp_alpha"
            exp_b = "exp_beta"
            payload = build_trip_payload(
                (exp_a, severe_initial_records(exp_a)),
                (exp_b, severe_initial_records(exp_b)),
            )
            run = pipe.run_scenario(payload)
            self.assertTrue(run["trip_results"][exp_a]["routed_to_control"])
            self.assertTrue(run["trip_results"][exp_b]["routed_to_control"])

            mixed = {
                "layer_id": LAYER,
                "batch_id": "BF-MIXED",
                "elapsed_cooldown_windows": 3,
                "reports": (
                    outcome_records(exp_a, dropout_treat=2, id_prefix="alpha-clean")
                    + outcome_records(exp_b, dropout_treat=28, id_prefix="beta-risk")
                ),
            }
            result = pipe.submit_backfill(mixed)
            actions = {d["experiment_id"]: d for d in result["decisions"]}
            self.assertEqual(actions[exp_a]["action"], ACTION_RESTORE_SPLIT)
            self.assertFalse(actions[exp_a]["routing"]["routed_to_control"])
            self.assertEqual(actions[exp_b]["action"], ACTION_KEEP_BACKFILL_RISK)
            self.assertTrue(actions[exp_b]["routing"]["routed_to_control"])

            snap = pipe.catalog_service.get_active_snapshot(LAYER)
            flags = {iv.experiment_id: iv.is_tripped_to_control for iv in snap.intervals}
            self.assertFalse(flags[exp_a])
            self.assertTrue(flags[exp_b])
            # Both conclusions are bound to the SAME published snapshot version.
            self.assertEqual(actions[exp_a]["routing"]["catalog_version"], snap.catalog_version)
            self.assertEqual(actions[exp_b]["routing"]["catalog_version"], snap.catalog_version)

            reqs = [ReaderAssignmentRequest(reader_id=f"g_reader_{i}", layer_id=LAYER) for i in range(240)]
            decisions, _disp, heads = pipe.backfill_service.route_readers(reqs, LAYER)
            for d in decisions:
                if d.experiment_id == exp_b:
                    self.assertEqual(d.routing_reason, "BREAKER_TRIPPED_TO_CONTROL")
                    self.assertEqual(d.variant_id, CTRL)
                elif d.experiment_id == exp_a:
                    self.assertNotEqual(d.routing_reason, "BREAKER_TRIPPED_TO_CONTROL")
            self.assertTrue(pipe.audit_service.verify_integrity().valid)
        finally:
            pipe.close()
            import shutil

            shutil.rmtree(tmp, ignore_errors=True)


class TestConcurrentBackfillRestoreConsistency(unittest.TestCase):
    """Concurrent backfill and restore threads never desynchronize routing from evaluation."""

    def test_concurrent_submissions_and_routes_keep_conclusion_correspondence(self) -> None:
        tmp = tempfile.mkdtemp(prefix="bb_conc_")
        pipe = EbookAbPipeline(state_dir=tmp)
        try:
            pipe.run_scenario(build_trip_payload())
            service = pipe.backfill_service
            route_samples: list[tuple[list, dict]] = []
            route_lock = threading.Lock()
            errors: list[BaseException] = []
            counter = iter(range(100000))

            def worker(worker_id: int) -> None:
                try:
                    for round_i in range(6):
                        unique = next(counter)
                        if (worker_id + round_i) % 3 == 0:
                            recs = outcome_records(
                                n_ctrl=10, n_treat=10, dropout_ctrl=2, dropout_treat=26,
                                id_prefix=f"w{worker_id}r{round_i}u{unique}",
                            )
                            elapsed = 0
                        else:
                            recs = outcome_records(
                                n_ctrl=10, n_treat=10, dropout_ctrl=2, dropout_treat=1,
                                id_prefix=f"w{worker_id}r{round_i}u{unique}",
                            )
                            elapsed = 1
                        submission = backfill_payload(
                            recs, batch_id=f"BF-CONC-{worker_id}-{round_i}", elapsed_cooldown_windows=elapsed
                        )
                        service.submit_dict(submission, LAYER)
                        # Retry the exact same batch: must be fully deduplicated.
                        retry = service.submit_dict(submission, LAYER)
                        self.assertEqual(retry.ingest.accepted_count, 0)

                    # Concurrent routing reads.
                    for _ in range(8):
                        reqs = [
                            ReaderAssignmentRequest(reader_id=f"conc_route_{worker_id}_{i}", layer_id=LAYER)
                            for i in range(30)
                        ]
                        decisions, _disp, heads = service.route_readers(reqs, LAYER)
                        with route_lock:
                            route_samples.append((decisions, heads))
                except BaseException as exc:  # pragma: no cover - surfaced below
                    errors.append(exc)

            def router() -> None:
                try:
                    for _ in range(20):
                        reqs = [ReaderAssignmentRequest(reader_id=f"conc_router_{i}", layer_id=LAYER) for i in range(50)]
                        decisions, _disp, heads = service.route_readers(reqs, LAYER)
                        with route_lock:
                            route_samples.append((decisions, heads))
                except BaseException as exc:  # pragma: no cover
                    errors.append(exc)

            with ThreadPoolExecutor(max_workers=8) as pool:
                futures = [pool.submit(worker, wid) for wid in range(6)]
                futures.append(pool.submit(router))
                for fut in futures:
                    fut.result(timeout=60)
            self.assertEqual(errors, [], msg="; ".join(repr(e) for e in errors))

            # Durable dedup: every distinct borrow key counted exactly once.
            ledger = service.ledger
            total_unique = ledger.count_reports(LAYER, EXP)
            self.assertGreater(total_unique, 0)
            # Each worker batch used 20 records with unique id prefixes per round;
            # retries never created extra rows.
            self.assertEqual(
                ledger.count_reports(layer_id=LAYER, experiment_id=EXP),
                len(ledger.list_reports(LAYER, EXP)),
            )

            # Every routed snapshot key must match the persisted routing head and
            # the routing reason must agree with the head's tripped conclusion.
            self.assertGreater(len(route_samples), 0)
            for decisions, heads in route_samples:
                head = heads.get(EXP)
                exp_decisions = [d for d in decisions if d.experiment_id == EXP]
                self.assertTrue(exp_decisions)
                keys = {(d.catalog_version, d.config_hash) for d in exp_decisions}
                self.assertEqual(len(keys), 1)
                if head is not None:
                    self.assertEqual((head.catalog_version, head.config_hash), next(iter(keys)))
                    if head.routed_to_control:
                        self.assertTrue(
                            all(d.routing_reason == "BREAKER_TRIPPED_TO_CONTROL" for d in exp_decisions)
                        )
                        self.assertTrue(all(d.variant_id == CTRL for d in exp_decisions))
                    else:
                        self.assertFalse(
                            any(d.routing_reason == "BREAKER_TRIPPED_TO_CONTROL" for d in exp_decisions)
                        )

            # Final head and committed snapshot agree exactly.
            snap = pipe.catalog_service.get_active_snapshot(LAYER)
            head = service.get_routing_conclusion(LAYER, EXP)
            self.assertIsNotNone(head)
            self.assertEqual(head.catalog_version, snap.catalog_version)
            self.assertEqual(head.config_hash, snap.config_hash)
            interval = next(iv for iv in snap.intervals if iv.experiment_id == EXP)
            self.assertEqual(head.routed_to_control, interval.is_tripped_to_control)
            self.assertTrue(pipe.audit_service.verify_integrity().valid)
        finally:
            pipe.close()
            import shutil

            shutil.rmtree(tmp, ignore_errors=True)


class TestBackfillHttpApi(unittest.TestCase):
    def test_http_submit_decide_state_and_assign(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            httpd, app = create_server(host="127.0.0.1", port=0, state_dir=tmpdir)
            port = httpd.server_address[1]
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            try:
                def post(path: str, payload: dict):
                    req = urllib.request.Request(
                        f"http://127.0.0.1:{port}{path}",
                        data=json.dumps(payload).encode("utf-8"),
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    with urllib.request.urlopen(req, timeout=10) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                def get(path: str):
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=10) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                # Allocate + trip the experiment through the existing API.
                alloc_body = {
                    "layer_id": LAYER,
                    "experiments": [
                        {
                            "experiment_id": EXP,
                            "traffic_ratio": 1.0,
                            "variants": [
                                {"variant_id": CTRL, "weight": 0.5, "is_control": True},
                                {"variant_id": TREAT, "weight": 0.5, "is_control": False},
                            ],
                        }
                    ],
                }
                st, alloc = post("/api/v1/ebook/slots/allocate", alloc_body)
                self.assertEqual(st, 200)
                st, trip = post("/api/v1/ebook/breaker/trip", {"layer_id": LAYER, "experiment_id": EXP})
                self.assertEqual(st, 200)
                self.assertTrue(trip["trip_result"]["routed_to_control"])

                bf = backfill_payload(outcome_records(id_prefix="http-clean"), elapsed_cooldown_windows=3)
                st, submitted = post("/api/v1/ebook/backfill/submit", bf)
                self.assertEqual(st, 200)
                self.assertEqual(submitted["decisions"][0]["action"], ACTION_RESTORE_SPLIT)

                st, state = get(f"/api/v1/ebook/readback/state?layer_id={LAYER}")
                self.assertEqual(st, 200)
                self.assertEqual(state["stats"]["unique_reports"], 60)
                self.assertGreaterEqual(len(state["routing_heads"]), 1)

                st, decided = post(
                    "/api/v1/ebook/readback/decide",
                    {"layer_id": LAYER, "experiment_id": EXP, "elapsed_cooldown_windows": 0},
                )
                self.assertEqual(st, 200)
                self.assertEqual(decided["action"], ACTION_ALREADY_OPEN)

                st, routed = post(
                    "/api/v1/ebook/readback/assign",
                    {"layer_id": LAYER, "reader_requests": [{"reader_id": f"http_r_{i}"} for i in range(60)]},
                )
                self.assertEqual(st, 200)
                self.assertEqual(len(routed["decisions"]), 60)
                self.assertIn(EXP, routed["routing_heads"])
                self.assertFalse(routed["routing_heads"][EXP]["routed_to_control"])

                st, routes = get("/routes")
                self.assertEqual(st, 200)
                paths = {r["path"] for r in routes["routes"]}
                self.assertIn("/api/v1/ebook/backfill/submit", paths)
                self.assertIn("/api/v1/ebook/readback/decide", paths)
                self.assertIn("/api/v1/ebook/readback/assign", paths)
            finally:
                httpd.shutdown()
                httpd.server_close()
                app.pipeline.close()
                thread.join(timeout=2)


class TestSubmissionParsing(unittest.TestCase):
    def test_parses_rich_and_flat_shapes_and_pending(self) -> None:
        sub = parse_backfill_submission(
            {
                "layer_id": "L",
                "batch_id": "B1",
                "elapsed_cooldown_windows": 2,
                "reports": [
                    {
                        "report_key": "rk-1",
                        "outcome": {
                            "reader_id": "r1", "experiment_id": "e1", "variant_id": "c",
                            "is_control": True, "exposure_ts": 1, "borrowed": True,
                            "chapter1_dropout": False,
                        },
                        "borrow_catalog_version": 7,
                    },
                    {
                        "reader_id": "r2", "experiment_id": "e1", "variant_id": "t",
                        "is_control": False, "exposure_ts": 2, "borrowed": True,
                        "chapter1_dropout": True,
                        "borrow_id": "b2",
                        "borrow_catalog_version": 6,
                    },
                ],
                "pending_borrows": [{"pending_key": "p1", "experiment_id": "e1", "borrow_id": "b3"}],
                "pending_counts": {"e1": 4},
            }
        )
        self.assertIsInstance(sub, BackfillSubmission)
        self.assertEqual(len(sub.reports), 2)
        self.assertEqual(sub.reports[0].effective_report_key(), "report:rk-1")
        self.assertEqual(sub.reports[0].effective_borrow_version(), 7)
        self.assertEqual(sub.reports[1].effective_report_key(), "borrow:b2")
        self.assertEqual(sub.reports[1].effective_borrow_version(), 6)
        self.assertEqual(len(sub.pending_borrows), 1)
        self.assertIsInstance(sub.pending_borrows[0], PendingBorrow)
        self.assertEqual(sub.extra_pending_counts, {"e1": 4})
        # Batch-level default version fills unattributed reports.
        sub2 = parse_backfill_submission(
            {"layer_id": "L", "source_catalog_version": 9, "borrow_outcomes": [
                {"reader_id": "r3", "experiment_id": "e2", "variant_id": "c", "is_control": True,
                 "exposure_ts": 3, "borrowed": True, "chapter1_dropout": False}
            ]}
        )
        self.assertEqual(sub2.reports[0].effective_borrow_version(sub2.source_catalog_version), 9)


if __name__ == "__main__":
    unittest.main()
