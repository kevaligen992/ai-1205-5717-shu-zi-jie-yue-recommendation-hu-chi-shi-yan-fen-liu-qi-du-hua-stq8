"""Pure standard-library ThreadingHTTPServer JSON API for ebook_ab_breaker."""

from __future__ import annotations

import argparse
import json
import threading
from dataclasses import asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from ebook_ab_breaker import __version__
from ebook_ab_breaker.backfill_readback import BackfillReadbackError
from ebook_ab_breaker.borrow_srm_detector import SrmDetectorError, VariantTrafficObservation
from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey
from ebook_ab_breaker.dropout_burn_monitor import DropoutMonitorError
from ebook_ab_breaker.ebook_exp_catalog import CatalogError
from ebook_ab_breaker.pipeline import (
    EbookAbPipeline,
    parse_borrow_outcomes,
    parse_demands,
    parse_rules,
)
from ebook_ab_breaker.reader_fnv_assigner import ReaderAssignerError, ReaderAssignmentRequest
from ebook_ab_breaker.shelf_mutex_slots import SlotAllocationError

ROUTES_INDEX: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service liveness and catalog head version"},
    {"method": "GET", "path": "/routes", "summary": "Structured route index"},
    {"method": "GET", "path": "/api/v1/ebook/catalog", "summary": "Inspect active layer snapshot and version history"},
    {"method": "GET", "path": "/api/v1/ebook/audit/records", "summary": "Query audit snapshots, trip vouchers, and hash chain"},
    {"method": "POST", "path": "/api/v1/ebook/slots/allocate", "summary": "Allocate zero-overlap half-open slots and commit snapshot"},
    {"method": "POST", "path": "/api/v1/ebook/assign", "summary": "Assign reader batch via salted 64-bit FNV-1a"},
    {"method": "POST", "path": "/api/v1/ebook/dropout/evaluate", "summary": "Evaluate leakage-free CUPED chapter-1 dropout rate"},
    {"method": "POST", "path": "/api/v1/ebook/srm/check", "summary": "Run LogSumExp-stabilized chi-square SRM check"},
    {"method": "POST", "path": "/api/v1/ebook/breaker/trip", "summary": "Manually trip an experiment to control and propagate cache invalidation"},
    {"method": "POST", "path": "/api/v1/ebook/backfill/submit", "summary": "Submit late borrow backfill with durable retry dedup and version attribution"},
    {"method": "POST", "path": "/api/v1/ebook/readback/decide", "summary": "Re-evaluate accumulated backfill and decide restore/hold ramp"},
    {"method": "GET", "path": "/api/v1/ebook/readback/state", "summary": "Inspect backfill ledger, pending slow reads, decisions, and routing heads"},
    {"method": "POST", "path": "/api/v1/ebook/readback/assign", "summary": "Assign readers under the serialized read-back routing conclusion"},
    {"method": "POST", "path": "/api/v1/ebook/pipeline/run", "summary": "Execute full end-to-end allocation, assignment, guardrail, and audit pipeline"},
)


class EbookApiApplication:
    """Thread-safe application state shared across HTTP handler threads."""

    def __init__(self, state_dir: str | Path | None = None, config_path: str | Path | None = None) -> None:
        self.pipeline = EbookAbPipeline(state_dir=state_dir, config_path=config_path)
        self._lock = threading.RLock()

    def handle_get(self, path: str, query: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
        with self._lock:
            default_layer = str(self.pipeline.config["default_layer_id"])
            if path == "/healthz":
                layer_id = query.get("layer_id", [default_layer])[0]
                return HTTPStatus.OK, {
                    "status": "ok",
                    "service": "ebook_ab_breaker",
                    "version": __version__,
                    "layer_id": layer_id,
                    "catalog_version": self.pipeline.catalog_service.get_active_version(layer_id),
                }
            if path == "/routes":
                return HTTPStatus.OK, {"service": "ebook_ab_breaker", "routes": list(ROUTES_INDEX)}
            if path == "/api/v1/ebook/catalog":
                layer_id = query.get("layer_id", [default_layer])[0]
                snap = self.pipeline.catalog_service.get_active_snapshot(layer_id)
                history = self.pipeline.catalog_service.list_versions(layer_id)
                return HTTPStatus.OK, {
                    "active_snapshot": asdict(snap),
                    "history": [asdict(h) for h in history],
                }
            if path == "/api/v1/ebook/audit/records":
                return HTTPStatus.OK, {
                    "snapshots": [asdict(s) for s in self.pipeline.audit_service.list_snapshots()],
                    "vouchers": [asdict(v) for v in self.pipeline.audit_service.list_vouchers()],
                    "integrity": asdict(self.pipeline.audit_service.verify_integrity()),
                }
            if path == "/api/v1/ebook/readback/state":
                layer_id = query.get("layer_id", [default_layer])[0]
                return HTTPStatus.OK, self.pipeline.backfill_service.state_overview(layer_id)
            return HTTPStatus.NOT_FOUND, {"error_code": "ERR_ROUTE_NOT_FOUND", "message": f"Unknown GET route {path}"}

    def handle_post(self, path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        with self._lock:
            default_layer = str(self.pipeline.config["default_layer_id"])
            if path == "/api/v1/ebook/slots/allocate":
                layer_id = str(body.get("layer_id", default_layer))
                total_slots = int(body.get("total_slots", self.pipeline.config["total_slots"]))
                demands = parse_demands(body.get("experiments", ()), layer_id)
                rules = parse_rules(body.get("targeting_rules", ()), layer_id)
                prior_v = self.pipeline.catalog_service.get_active_version(layer_id)
                snapshot = self.pipeline.slots_service.allocate_layer(
                    layer_id=layer_id,
                    demands=demands,
                    rules=rules,
                    total_slots=total_slots,
                    catalog_version=prior_v + 1,
                    hash_salt=str(body.get("hash_salt", "ebook_shelf_salt_v1")),
                )
                rec, evt = self.pipeline.catalog_service.publish_snapshot(
                    snapshot=snapshot,
                    reason="api_slots_allocate",
                    expected_prior_version=prior_v,
                )
                self.pipeline.audit_service.record_snapshot(snapshot)
                self.pipeline.assigner_service.sync_snapshot_key(snapshot)
                return HTTPStatus.OK, {
                    "snapshot": asdict(snapshot),
                    "catalog_record": asdict(rec),
                    "invalidation_event": asdict(evt),
                }

            if path == "/api/v1/ebook/assign":
                layer_id = str(body.get("layer_id", default_layer))
                snapshot = self.pipeline.catalog_service.get_active_snapshot(layer_id)
                reqs = [
                    ReaderAssignmentRequest(
                        reader_id=str(r["reader_id"]),
                        layer_id=str(r.get("layer_id", layer_id)),
                        audience_segment=str(r.get("audience_segment", "general")),
                        request_ts=int(r.get("request_ts", 0)),
                    )
                    for r in body.get("reader_requests", ())
                ]
                decisions, dispersion = self.pipeline.assigner_service.assign_batch(reqs, snapshot)
                return HTTPStatus.OK, {
                    "dispersion": asdict(dispersion),
                    "decisions": [asdict(d) for d in decisions],
                }

            if path == "/api/v1/ebook/dropout/evaluate":
                layer_id = str(body.get("layer_id", default_layer))
                experiment_id = str(body["experiment_id"])
                outcomes = parse_borrow_outcomes(body.get("borrow_outcomes", ()))
                try:
                    key = self.pipeline.catalog_service.get_active_key(layer_id)
                except CatalogError:
                    key = CacheInvalidationKey(
                        catalog_version=int(body.get("catalog_version", 1)),
                        config_hash=str(body.get("config_hash", "ad_hoc_eval")),
                    )
                report = self.pipeline.monitor_service.evaluate_experiment(experiment_id, outcomes, key=key)
                return HTTPStatus.OK, asdict(report)

            if path == "/api/v1/ebook/srm/check":
                experiment_id = str(body["experiment_id"])
                observations = [
                    VariantTrafficObservation(
                        variant_id=str(o["variant_id"]),
                        observed_count=int(o["observed_count"]),
                        expected_slot_weight=float(o["expected_slot_weight"]),
                    )
                    for o in body.get("observations", ())
                ]
                res = self.pipeline.srm_service.check_observations(experiment_id, observations)
                return HTTPStatus.OK, asdict(res)

            if path == "/api/v1/ebook/breaker/trip":
                layer_id = str(body.get("layer_id", default_layer))
                experiment_id = str(body["experiment_id"])
                snapshot = self.pipeline.catalog_service.get_active_snapshot(layer_id)
                target_iv = next((iv for iv in snapshot.intervals if iv.experiment_id == experiment_id), None)
                ctrl_vid = target_iv.control_variant_id if target_iv else str(body.get("control_variant_id", "control"))
                active_key = CacheInvalidationKey(snapshot.catalog_version, snapshot.config_hash)
                trip_res = self.pipeline.breaker_service.manual_trip_to_control(
                    experiment_id=experiment_id,
                    layer_id=layer_id,
                    control_variant_id=ctrl_vid,
                    active_key=active_key,
                )
                updated_snap = self.pipeline.slots_service.apply_breaker_trip(
                    layer_id=layer_id,
                    tripped_experiment_ids={experiment_id},
                    new_catalog_version=trip_res.next_catalog_version,
                )
                _, evt = self.pipeline.catalog_service.publish_snapshot(
                    snapshot=updated_snap,
                    reason=f"manual_trip:{experiment_id}",
                    expected_prior_version=snapshot.catalog_version,
                )
                self.pipeline.audit_service.record_snapshot(updated_snap)
                if trip_res.voucher is not None:
                    self.pipeline.audit_service.record_trip_voucher(trip_res.voucher)
                self.pipeline.assigner_service.sync_snapshot_key(updated_snap)
                self.pipeline.monitor_service.sync_version(
                    experiment_id,
                    CacheInvalidationKey(updated_snap.catalog_version, updated_snap.config_hash),
                )
                return HTTPStatus.OK, {
                    "trip_result": asdict(trip_res),
                    "updated_snapshot": asdict(updated_snap),
                    "invalidation_event": asdict(evt),
                }

            if path == "/api/v1/ebook/backfill/submit":
                result = self.pipeline.submit_backfill(body, layer_id=str(body.get("layer_id", default_layer)))
                return HTTPStatus.OK, result

            if path == "/api/v1/ebook/readback/decide":
                experiment_id = str(body["experiment_id"])
                layer_id = str(body.get("layer_id", default_layer))
                decision = self.pipeline.evaluate_readback(
                    experiment_id,
                    layer_id=layer_id,
                    elapsed_cooldown_windows=int(body.get("elapsed_cooldown_windows", 0) or 0),
                    extra_pending_count=int(body.get("extra_pending_count", 0) or 0),
                )
                return HTTPStatus.OK, decision

            if path == "/api/v1/ebook/readback/assign":
                layer_id = str(body.get("layer_id", default_layer))
                reqs = [
                    ReaderAssignmentRequest(
                        reader_id=str(r["reader_id"]),
                        layer_id=str(r.get("layer_id", layer_id)),
                        audience_segment=str(r.get("audience_segment", "general")),
                        request_ts=int(r.get("request_ts", 0)),
                    )
                    for r in body.get("reader_requests", ())
                ]
                decisions, dispersion, heads = self.pipeline.backfill_service.route_readers(reqs, layer_id)
                return HTTPStatus.OK, {
                    "dispersion": asdict(dispersion),
                    "decisions": [asdict(d) for d in decisions],
                    "routing_heads": {k: asdict(v) for k, v in heads.items()},
                }

            if path == "/api/v1/ebook/pipeline/run":
                result = self.pipeline.run_scenario(body)
                return HTTPStatus.OK, result

            return HTTPStatus.NOT_FOUND, {"error_code": "ERR_ROUTE_NOT_FOUND", "message": f"Unknown POST route {path}"}


def make_handler_class(app: EbookApiApplication) -> type[BaseHTTPRequestHandler]:
    """Bind EbookApiApplication instance to a BaseHTTPRequestHandler subclass."""

    class EbookApiHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            query = parse_qs(parsed.query)
            try:
                status, payload = app.handle_get(parsed.path, query)
            except CatalogError as exc:
                status, payload = HTTPStatus.NOT_FOUND, {"error_code": exc.code, "message": exc.message}
            except Exception as exc:
                status, payload = HTTPStatus.INTERNAL_SERVER_ERROR, {"error_code": "ERR_INTERNAL", "message": str(exc)}
            self._send_json(status, payload)

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            content_len = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(content_len) if content_len > 0 else b"{}"
            try:
                body = json.loads(raw_body.decode("utf-8"))
                if not isinstance(body, dict):
                    raise ValueError("Request body must be a JSON object")
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error_code": "ERR_INVALID_JSON", "message": str(exc)})
                return

            try:
                status, payload = app.handle_post(parsed.path, body)
            except (SlotAllocationError, ReaderAssignerError, DropoutMonitorError, SrmDetectorError, BackfillReadbackError) as exc:
                status, payload = HTTPStatus.UNPROCESSABLE_ENTITY, {"error_code": exc.code, "message": exc.message}
            except CatalogError as exc:
                status, payload = HTTPStatus.CONFLICT, {"error_code": exc.code, "message": exc.message}
            except KeyError as exc:
                status, payload = HTTPStatus.BAD_REQUEST, {"error_code": "ERR_MISSING_FIELD", "message": str(exc)}
            except Exception as exc:
                status, payload = HTTPStatus.INTERNAL_SERVER_ERROR, {"error_code": "ERR_INTERNAL", "message": str(exc)}
            self._send_json(status, payload)

    return EbookApiHandler


def create_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    state_dir: str | Path | None = None,
    config_path: str | Path | None = None,
) -> tuple[ThreadingHTTPServer, EbookApiApplication]:
    """Instantiate ThreadingHTTPServer and backing EbookApiApplication."""
    app = EbookApiApplication(state_dir=state_dir, config_path=config_path)
    handler_cls = make_handler_class(app)
    httpd = ThreadingHTTPServer((host, port), handler_cls)
    return httpd, app


def run_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    state_dir: str | Path | None = None,
    config_path: str | Path | None = None,
) -> None:
    """Start blocking HTTP API server."""
    httpd, app = create_server(host=host, port=port, state_dir=state_dir, config_path=config_path)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
        app.pipeline.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="E-book AB breaker pure-stdlib HTTP API server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--state-dir", default=None)
    parser.add_argument("--config", default=None)
    args = parser.parse_args()
    run_server(host=args.host, port=args.port, state_dir=args.state_dir, config_path=args.config)


if __name__ == "__main__":
    main()
