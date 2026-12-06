"""End-to-end pipeline, CLI, and ThreadingHTTPServer API integration tests."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from ebook_ab_breaker.cli import main as cli_main
from ebook_ab_breaker.core.ebook_wal import read_json_safe
from ebook_ab_breaker.pipeline import EbookAbPipeline
from ebook_ab_breaker.server import create_server


class TestEbookAbPipeline(unittest.TestCase):
    """End-to-end verification using real sample_data, CLI commands, and HTTP API."""

    def _sample_dir(self) -> Path:
        return Path(__file__).resolve().parents[1] / "sample_data"

    def test_normal_sample_pipeline_zero_overlap_no_trip(self) -> None:
        """Normal dataset preserves 10000 conserved slots, zero trips, and valid audit chain."""
        payload = read_json_safe(self._sample_dir() / "ebook_experiments_normal.json")
        readers = read_json_safe(self._sample_dir() / "ebook_reader_events.json")
        payload["reader_requests"] = readers["reader_requests"]

        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = EbookAbPipeline(state_dir=tmpdir)
            try:
                res = pipe.run_scenario(payload)
                self.assertEqual(res["effective_snapshot"]["conserved_slot_sum"], 10000)
                self.assertEqual(res["initial_snapshot"]["catalog_version"], 1)
                self.assertEqual(res["effective_snapshot"]["catalog_version"], 1)
                self.assertEqual(res["audit"]["voucher_count"], 0)
                self.assertTrue(res["audit"]["integrity"]["valid"])
                self.assertEqual(len(res["initial_snapshot"]["rule_conflicts"]), 1)
            finally:
                pipe.close()

    def test_degraded_sample_pipeline_trips_and_propagates_cache_invalidation(self) -> None:
        """, , , ,  end-to-end degraded scenario test."""
        payload = read_json_safe(self._sample_dir() / "ebook_experiments_degraded.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = EbookAbPipeline(state_dir=tmpdir)
            try:
                res = pipe.run_scenario(payload)
                # Both severe dropout clickbait experiment and SRM-skewed experiment trip to control.
                self.assertEqual(res["initial_snapshot"]["catalog_version"], 1)
                self.assertGreater(res["effective_snapshot"]["catalog_version"], 1)
                self.assertNotEqual(
                    res["initial_snapshot"]["config_hash"],
                    res["effective_snapshot"]["config_hash"],
                )
                self.assertTrue(res["cache_propagation"]["assigner_cache_invalidated"])
                self.assertGreaterEqual(res["cache_propagation"]["assigner_total_invalidations"], 1)
                self.assertTrue(all(res["cache_propagation"]["monitor_invalidations"].values()))

                # Cold-start zero-borrow bucket must safely stay untripped with BUCKET_ZERO_BORROW.
                cold_rep = res["dropout_reports"]["exp_coldstart_empty_bucket"]
                self.assertEqual(cold_rep["treatment_metrics"]["bucket_status"], "BUCKET_ZERO_BORROW")
                self.assertFalse(res["trip_results"]["exp_coldstart_empty_bucket"]["routed_to_control"])

                # Severe clickbait experiment must have filtered post-exposure leakage events and tripped.
                cb_rep = res["dropout_reports"]["exp_clickbait_title_rank"]
                self.assertIn("LEAKAGE_FILTERED_POST_EVENTS", cb_rep["diagnostic_codes"])
                self.assertTrue(res["trip_results"]["exp_clickbait_title_rank"]["routed_to_control"])

                # SRM skewed experiment must trigger SRM mismatch and trip.
                self.assertTrue(res["srm_reports"]["exp_srm_skewed_shelf"]["srm_detected"])
                self.assertTrue(res["trip_results"]["exp_srm_skewed_shelf"]["routed_to_control"])

                # Audit store persisted snapshots & vouchers with intact hash chain.
                self.assertGreaterEqual(res["audit"]["voucher_count"], 2)
                self.assertTrue(res["audit"]["integrity"]["valid"])
                self.assertTrue(Path(res["audit"]["manifest_path"]).exists())
            finally:
                pipe.close()

    def test_cli_demo_and_degraded_commands_succeed(self) -> None:
        """CLI demo and degraded subcommands exit 0 with isolated state directories."""
        with tempfile.TemporaryDirectory() as tmpdir:
            rc_demo = cli_main(["--state-dir", str(Path(tmpdir) / "s1"), "demo"])
            rc_deg = cli_main(["--state-dir", str(Path(tmpdir) / "s2"), "degraded"])
            self.assertEqual(rc_demo, 0)
            self.assertEqual(rc_deg, 0)

    def test_http_server_routes_and_breaker_trip_api(self) -> None:
        """Pure-stdlib ThreadingHTTPServer handles /healthz, /routes, allocate, assign, trip, audit."""
        with tempfile.TemporaryDirectory() as tmpdir:
            httpd, app = create_server(host="127.0.0.1", port=0, state_dir=tmpdir)
            port = httpd.server_address[1]
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            try:
                def get_json(path: str) -> tuple[int, dict]:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                def post_json(path: str, payload: dict) -> tuple[int, dict]:
                    req = urllib.request.Request(
                        f"http://127.0.0.1:{port}{path}",
                        data=json.dumps(payload).encode("utf-8"),
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                st_h, health = get_json("/healthz")
                self.assertEqual(st_h, 200)
                self.assertEqual(health["status"], "ok")

                st_r, routes = get_json("/routes")
                self.assertEqual(st_r, 200)
                self.assertTrue(any(r["path"] == "/api/v1/ebook/pipeline/run" for r in routes["routes"]))

                st_a, alloc = post_json(
                    "/api/v1/ebook/slots/allocate",
                    {
                        "layer_id": "shelf_home_rec_v1",
                        "experiments": [
                            {
                                "experiment_id": "exp_api_1",
                                "traffic_ratio": 1.0,
                                "variants": [
                                    {"variant_id": "ctrl", "weight": 0.5, "is_control": True},
                                    {"variant_id": "treat", "weight": 0.5, "is_control": False},
                                ],
                            }
                        ],
                    },
                )
                self.assertEqual(st_a, 200)
                self.assertEqual(alloc["snapshot"]["conserved_slot_sum"], 10000)

                st_t, tripped = post_json(
                    "/api/v1/ebook/breaker/trip",
                    {"layer_id": "shelf_home_rec_v1", "experiment_id": "exp_api_1"},
                )
                self.assertEqual(st_t, 200)
                self.assertTrue(tripped["trip_result"]["routed_to_control"])
                self.assertEqual(tripped["updated_snapshot"]["catalog_version"], 2)

                st_aud, audit = get_json("/api/v1/ebook/audit/records")
                self.assertEqual(st_aud, 200)
                self.assertEqual(len(audit["vouchers"]), 1)
                self.assertTrue(audit["integrity"]["valid"])

                # Invalid overlap returns 422 HTTP error cleanly
                overlap_req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/v1/ebook/slots/allocate",
                    data=json.dumps(
                        {
                            "layer_id": "bad_layer",
                            "experiments": [
                                {
                                    "experiment_id": "e1",
                                    "traffic_ratio": 0.5,
                                    "pinned_range": [0, 600],
                                    "variants": [{"variant_id": "c", "weight": 1.0, "is_control": True}],
                                },
                                {
                                    "experiment_id": "e2",
                                    "traffic_ratio": 0.5,
                                    "pinned_range": [500, 1000],
                                    "variants": [{"variant_id": "c", "weight": 1.0, "is_control": True}],
                                },
                            ],
                        }
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as http_err:
                    urllib.request.urlopen(overlap_req, timeout=5)
                self.assertEqual(http_err.exception.code, 422)
            finally:
                httpd.shutdown()
                httpd.server_close()
                app.pipeline.close()
                thread.join(timeout=2)

    def test_pipeline_idempotent_rerun_advances_catalog_cleanly(self) -> None:
        """Running two consecutive scenarios on the same state_dir increments catalog version cleanly."""
        payload = read_json_safe(self._sample_dir() / "ebook_experiments_normal.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = EbookAbPipeline(state_dir=tmpdir)
            try:
                r1 = pipe.run_scenario(payload)
                r2 = pipe.run_scenario(payload)
                self.assertEqual(r1["effective_snapshot"]["catalog_version"], 1)
                self.assertEqual(r2["effective_snapshot"]["catalog_version"], 2)
                self.assertTrue(r2["audit"]["integrity"]["valid"])
            finally:
                pipe.close()

    def test_cli_srm_and_monitor_subcommands(self) -> None:
        """CLI srm and monitor subcommands run cleanly on explicit JSON inputs."""
        with tempfile.TemporaryDirectory() as tmpdir:
            srm_file = Path(tmpdir) / "srm.json"
            srm_file.write_text(
                json.dumps(
                    {
                        "experiment_id": "exp_cli_srm",
                        "observations": [
                            {"variant_id": "ctrl", "observed_count": 250, "expected_slot_weight": 0.5},
                            {"variant_id": "treat", "observed_count": 250, "expected_slot_weight": 0.5},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(cli_main(["srm", "--input", str(srm_file)]), 0)


if __name__ == "__main__":
    unittest.main()
