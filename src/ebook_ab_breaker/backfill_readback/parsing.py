"""JSON parsing for backfill submissions and persisted report reconstruction."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from ebook_ab_breaker.dropout_burn_monitor.contracts import (
    BorrowOutcomeRecord,
    ReaderHistoryEvent,
)

from .contracts import BackfillReport, BackfillSubmission, PendingBorrow


def outcome_from_dict(data: Mapping[str, Any]) -> BorrowOutcomeRecord:
    """Reconstruct a BorrowOutcomeRecord from a JSON-ready mapping."""
    history = tuple(
        ReaderHistoryEvent(
            reader_id=str(h.get("reader_id", data.get("reader_id", ""))),
            event_ts=int(h["event_ts"]),
            chapter_completion_rate=float(h["chapter_completion_rate"]),
        )
        for h in data.get("history_events", ()) or ()
    )
    return BorrowOutcomeRecord(
        reader_id=str(data["reader_id"]),
        experiment_id=str(data["experiment_id"]),
        variant_id=str(data["variant_id"]),
        is_control=bool(data.get("is_control", False)),
        exposure_ts=int(data.get("exposure_ts", 0)),
        borrowed=bool(data.get("borrowed", False)),
        chapter1_dropout=bool(data.get("chapter1_dropout", False)),
        history_events=history,
        borrow_id=_opt_str(data.get("borrow_id")),
        book_id=_opt_str(data.get("book_id")),
        borrow_catalog_version=_opt_int(
            data.get("borrow_catalog_version")
            if data.get("borrow_catalog_version") is not None
            else data.get("catalog_version")
        ),
        borrow_config_hash=_opt_str(
            data.get("borrow_config_hash")
            if data.get("borrow_config_hash") is not None
            else data.get("config_hash")
        ),
        report_ts=_opt_int(data.get("report_ts")),
    )


def report_from_dict(data: Mapping[str, Any]) -> BackfillReport:
    """Reconstruct a BackfillReport from its persisted JSON representation."""
    outcome_data = data.get("outcome")
    if isinstance(outcome_data, Mapping):
        outcome = outcome_from_dict(outcome_data)
    else:
        outcome = outcome_from_dict(data)  # flat representation
    return BackfillReport(
        outcome=outcome,
        report_key=_opt_str(data.get("report_key")),
        borrow_id=_opt_str(data.get("borrow_id")),
        borrow_catalog_version=_opt_int(data.get("borrow_catalog_version")),
        borrow_config_hash=_opt_str(data.get("borrow_config_hash")),
        reported_at_ts=_opt_int(data.get("reported_at_ts")),
    )


def parse_pending_borrow(raw: Mapping[str, Any], default_experiment_id: str | None = None) -> PendingBorrow:
    key = str(
        raw.get("pending_key")
        or raw.get("pending_id")
        or raw.get("borrow_key")
        or raw.get("borrow_id")
        or raw.get("report_key")
        or f"pending-{raw.get('experiment_id', default_experiment_id or 'exp')}-{raw.get('reader_id', '')}-{raw.get('exposure_ts', '')}"
    )
    experiment_id = str(raw.get("experiment_id") or default_experiment_id or "")
    if not experiment_id:
        raise ValueError("PendingBorrow requires experiment_id")
    return PendingBorrow(
        pending_key=key,
        experiment_id=experiment_id,
        variant_id=_opt_str(raw.get("variant_id")),
        borrow_catalog_version=_opt_int(
            raw.get("borrow_catalog_version") if raw.get("borrow_catalog_version") is not None else raw.get("catalog_version")
        ),
        borrow_id=_opt_str(raw.get("borrow_id")),
    )


def _parse_report_item(item: Mapping[str, Any]) -> BackfillReport:
    explicit_key = _opt_str(
        item.get("report_key")
        or item.get("idempotency_key")
        or item.get("report_id")
        or item.get("event_id")
        or item.get("dedupe_key")
    )
    nested = item.get("outcome")
    if not isinstance(nested, Mapping):
        for alias in ("record", "borrow_record", "outcome_record", "event"):
            if isinstance(item.get(alias), Mapping):
                nested = item[alias]
                break
    if isinstance(nested, Mapping):
        report = report_from_dict(item if isinstance(item.get("outcome"), Mapping) else {**item, "outcome": nested})
        # Top-level metadata on the wrapper wins / fills gaps.
        outcome = report.outcome
        borrow_version = report.borrow_catalog_version or _opt_int(item.get("borrow_catalog_version") or item.get("catalog_version"))
        borrow_hash = report.borrow_config_hash or _opt_str(item.get("borrow_config_hash") or item.get("config_hash"))
        return BackfillReport(
            outcome=outcome,
            report_key=report.report_key or explicit_key,
            borrow_id=report.borrow_id or _opt_str(item.get("borrow_id")),
            borrow_catalog_version=borrow_version,
            borrow_config_hash=borrow_hash,
            reported_at_ts=report.reported_at_ts or _opt_int(item.get("reported_at_ts") or item.get("report_ts")),
        )
    # Flat outcome mapping with optional transport metadata.
    outcome = outcome_from_dict(item)
    return BackfillReport(
        outcome=outcome,
        report_key=explicit_key,
        borrow_id=_opt_str(item.get("borrow_id") or outcome.borrow_id),
        borrow_catalog_version=outcome.borrow_catalog_version,
        borrow_config_hash=outcome.borrow_config_hash,
        reported_at_ts=outcome.report_ts,
    )


def parse_backfill_submission(
    raw: Mapping[str, Any],
    default_layer_id: str = "shelf_home_rec_v1",
) -> BackfillSubmission:
    """Parse a flexible JSON submission into a typed BackfillSubmission.

    Accepted report containers: ``reports`` (rich ``BackfillReport`` items or
    flat outcome dicts) or ``borrow_outcomes`` (pipeline/monitor-style flat
    records, optionally carrying ``borrow_id`` / ``borrow_catalog_version``).
    """
    if not isinstance(raw, Mapping):
        raise ValueError("Backfill submission must be a JSON object")

    layer_id = str(raw.get("layer_id") or default_layer_id)

    raw_reports: Sequence[Any] = raw.get("reports") or raw.get("backfill_reports") or raw.get("borrow_outcomes") or ()
    reports = tuple(_parse_report_item(item) for item in raw_reports if isinstance(item, Mapping))

    raw_pending = raw.get("pending_borrows")
    if raw_pending is None:
        raw_pending = raw.get("pending") or raw.get("pending_items") or raw.get("pending_borrow") or ()
    default_exp = str(raw.get("experiment_id")) if raw.get("experiment_id") else None
    pending = tuple(
        parse_pending_borrow(item, default_experiment_id=default_exp)
        for item in raw_pending
        if isinstance(item, Mapping)
    ) if isinstance(raw_pending, (list, tuple)) else ()

    extra_counts: dict[str, int] = {}
    pending_counts = raw.get("pending_counts") or raw.get("pending_by_experiment") or raw.get("unreported_counts")
    if isinstance(pending_counts, Mapping):
        for exp_id, count in pending_counts.items():
            extra_counts[str(exp_id)] = max(0, int(count))
    for count_field in (
        "pending_count",
        "unreported_count",
        "outstanding_count",
        "pending_reports_count",
        "slow_read_pending_count",
    ):
        if raw.get(count_field) is not None and default_exp:
            extra_counts[default_exp] = extra_counts.get(default_exp, 0) + max(0, int(raw[count_field]))
    # A bare integer "pending_reports"/"unreported"/"outstanding" is an anonymous count.
    for count_field in ("pending_reports", "unreported", "outstanding"):
        value = raw.get(count_field)
        if isinstance(value, int) and not isinstance(value, bool) and default_exp:
            extra_counts[default_exp] = extra_counts.get(default_exp, 0) + max(0, value)

    batch_id = _opt_str(raw.get("batch_id") or raw.get("submission_id") or raw.get("request_id"))

    return BackfillSubmission(
        layer_id=layer_id,
        reports=reports,
        batch_id=batch_id,
        submitted_at_ts=_opt_int(raw.get("submitted_at_ts") or raw.get("received_at_ts")),
        elapsed_cooldown_windows=max(0, int(raw.get("elapsed_cooldown_windows", 0) or 0)),
        source_catalog_version=_opt_int(raw.get("source_catalog_version") or raw.get("borrow_catalog_version")),
        source_config_hash=_opt_str(raw.get("source_config_hash") or raw.get("borrow_config_hash")),
        pending_borrows=pending,
        extra_pending_counts=extra_counts,
        decide=bool(raw.get("decide", True)),
    )


def _opt_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text or None


def _opt_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    return int(value)
