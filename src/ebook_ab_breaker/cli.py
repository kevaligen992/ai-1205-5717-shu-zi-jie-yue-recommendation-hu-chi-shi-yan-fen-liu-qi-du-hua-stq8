"""Command-line interface for ebook_ab_breaker subcommands and sample demos."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path
from typing import Any, Sequence

from ebook_ab_breaker.borrow_srm_detector import BorrowSrmDetectorService, VariantTrafficObservation
from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey, read_json_safe
from ebook_ab_breaker.dropout_burn_monitor import DropoutBurnMonitorService
from ebook_ab_breaker.pipeline import (
    EbookAbPipeline,
    parse_borrow_outcomes,
    parse_demands,
    parse_rules,
)
from ebook_ab_breaker.reader_fnv_assigner import (
    ReaderAssignmentRequest,
    ReaderFnvAssignerService,
)
from ebook_ab_breaker.shelf_mutex_slots import ShelfMutexSlotsService


def _default_sample_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "sample_data"


def _load_json_input(path_str: str) -> dict[str, Any]:
    data = read_json_safe(path_str, default=None)
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {path_str}")
    return data


def _cmd_demo(args: argparse.Namespace) -> int:
    sample_dir = _default_sample_dir()
    normal_path = Path(args.input) if args.input else sample_dir / "ebook_experiments_normal.json"
    reader_path = sample_dir / "ebook_reader_events.json"

    payload = _load_json_input(str(normal_path))
    if not payload.get("reader_requests") and reader_path.exists():
        reader_data = _load_json_input(str(reader_path))
        payload["reader_requests"] = reader_data.get("reader_requests", [])

    pipeline = EbookAbPipeline(state_dir=args.state_dir, config_path=args.config)
    try:
        result = pipeline.run_scenario(payload)
    finally:
        pipeline.close()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def _cmd_degraded(args: argparse.Namespace) -> int:
    sample_dir = _default_sample_dir()
    degraded_path = Path(args.input) if args.input else sample_dir / "ebook_experiments_degraded.json"
    payload = _load_json_input(str(degraded_path))

    pipeline = EbookAbPipeline(state_dir=args.state_dir, config_path=args.config)
    try:
        result = pipeline.run_scenario(payload)
    finally:
        pipeline.close()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def _cmd_allocate(args: argparse.Namespace) -> int:
    payload = _load_json_input(args.input)
    layer_id = str(payload.get("layer_id", "shelf_home_rec_v1"))
    total_slots = int(payload.get("total_slots", 10000))
    demands = parse_demands(payload.get("experiments", ()), layer_id)
    rules = parse_rules(payload.get("targeting_rules", ()), layer_id)

    svc = ShelfMutexSlotsService()
    snapshot = svc.allocate_layer(
        layer_id=layer_id,
        demands=demands,
        rules=rules,
        total_slots=total_slots,
        catalog_version=int(payload.get("catalog_version", 1)),
        hash_salt=str(payload.get("hash_salt", "ebook_shelf_salt_v1")),
    )
    print(json.dumps(asdict(snapshot), ensure_ascii=False, indent=2))
    return 0


def _cmd_assign(args: argparse.Namespace) -> int:
    payload = _load_json_input(args.input)
    layer_id = str(payload.get("layer_id", "shelf_home_rec_v1"))
    total_slots = int(payload.get("total_slots", 10000))
    demands = parse_demands(payload.get("experiments", ()), layer_id)
    rules = parse_rules(payload.get("targeting_rules", ()), layer_id)

    slots_svc = ShelfMutexSlotsService()
    snapshot = slots_svc.allocate_layer(
        layer_id=layer_id,
        demands=demands,
        rules=rules,
        total_slots=total_slots,
        catalog_version=int(payload.get("catalog_version", 1)),
        hash_salt=str(payload.get("hash_salt", "ebook_shelf_salt_v1")),
    )
    reqs = [
        ReaderAssignmentRequest(
            reader_id=str(r["reader_id"]),
            layer_id=str(r.get("layer_id", layer_id)),
            audience_segment=str(r.get("audience_segment", "general")),
            request_ts=int(r.get("request_ts", 0)),
        )
        for r in payload.get("reader_requests", ())
    ]
    assigner = ReaderFnvAssignerService()
    decisions, dispersion = assigner.assign_batch(reqs, snapshot)
    print(
        json.dumps(
            {"dispersion": asdict(dispersion), "decisions": [asdict(d) for d in decisions]},
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


def _cmd_monitor(args: argparse.Namespace) -> int:
    payload = _load_json_input(args.input)
    experiment_id = str(payload["experiment_id"])
    outcomes = parse_borrow_outcomes(payload.get("borrow_outcomes", ()))
    key = CacheInvalidationKey(
        catalog_version=int(payload.get("catalog_version", 1)),
        config_hash=str(payload.get("config_hash", "manual_eval")),
    )
    svc = DropoutBurnMonitorService(min_sample_size=int(payload.get("min_sample_size", 10)))
    report = svc.evaluate_experiment(experiment_id, outcomes, key=key)
    print(json.dumps(asdict(report), ensure_ascii=False, indent=2))
    return 0


def _cmd_srm(args: argparse.Namespace) -> int:
    payload = _load_json_input(args.input)
    experiment_id = str(payload["experiment_id"])
    obs = [
        VariantTrafficObservation(
            variant_id=str(o["variant_id"]),
            observed_count=int(o["observed_count"]),
            expected_slot_weight=float(o["expected_slot_weight"]),
        )
        for o in payload.get("observations", ())
    ]
    svc = BorrowSrmDetectorService(
        alpha=float(payload.get("alpha", 0.001)),
        min_total_observations=int(payload.get("min_total_observations", 50)),
    )
    res = svc.check_observations(experiment_id, obs)
    print(json.dumps(asdict(res), ensure_ascii=False, indent=2))
    return 0


def _cmd_backfill(args: argparse.Namespace) -> int:
    """Submit a late-sample backfill batch and apply the read-back ramp decision."""
    payload = _load_json_input(args.input)
    pipeline = EbookAbPipeline(state_dir=args.state_dir, config_path=args.config)
    try:
        result = pipeline.submit_backfill(payload)
    finally:
        pipeline.close()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def _cmd_serve(args: argparse.Namespace) -> int:
    from ebook_ab_breaker.server import run_server

    run_server(host=args.host, port=args.port, state_dir=args.state_dir, config_path=args.config)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ebook-ab-breaker",
        description="Public digital library recommendation mutex bucketing and dropout circuit breaker CLI.",
    )
    parser.add_argument("--state-dir", default=None, help="Writable directory for WAL DB and audit artifacts")
    parser.add_argument("--config", default=None, help="Optional JSON config override path")

    subparsers = parser.add_subparsers(dest="command", required=True)

    p_demo = subparsers.add_parser("demo", help="Run normal mutex allocation and guardrail pipeline demo")
    p_demo.add_argument("--input", default=None, help="Optional normal scenario JSON path")
    p_demo.set_defaults(func=_cmd_demo)

    p_deg = subparsers.add_parser("degraded", help="Run degraded scenario with conflicts, SRM, and breaker trip")
    p_deg.add_argument("--input", default=None, help="Optional degraded scenario JSON path")
    p_deg.set_defaults(func=_cmd_degraded)

    p_alloc = subparsers.add_parser("allocate", help="Allocate mutually exclusive slot intervals")
    p_alloc.add_argument("--input", required=True, help="Allocation JSON file path")
    p_alloc.set_defaults(func=_cmd_allocate)

    p_assign = subparsers.add_parser("assign", help="Assign readers via salted 64-bit FNV-1a")
    p_assign.add_argument("--input", required=True, help="Assignment JSON file path")
    p_assign.set_defaults(func=_cmd_assign)

    p_mon = subparsers.add_parser("monitor", help="Evaluate CUPED chapter-1 dropout guardrail")
    p_mon.add_argument("--input", required=True, help="Monitor JSON file path")
    p_mon.set_defaults(func=_cmd_monitor)

    p_srm = subparsers.add_parser("srm", help="Run Sample Ratio Mismatch chi-square check")
    p_srm.add_argument("--input", required=True, help="SRM observations JSON file path")
    p_srm.set_defaults(func=_cmd_srm)

    p_bf = subparsers.add_parser(
        "backfill",
        help="Submit late borrow backfill with dedup and decide read-back traffic restoration",
    )
    p_bf.add_argument("--input", required=True, help="Backfill submission JSON file path")
    p_bf.set_defaults(func=_cmd_backfill)

    p_srv = subparsers.add_parser("serve", help="Start pure-stdlib ThreadingHTTPServer API")
    p_srv.add_argument("--host", default="0.0.0.0")
    p_srv.add_argument("--port", type=int, default=8000)
    p_srv.set_defaults(func=_cmd_serve)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except Exception as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
