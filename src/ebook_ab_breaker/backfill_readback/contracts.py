"""Contracts for late-sample backfill (补报) and read-back ramp recovery (回读放量).

The subsystem closes the loop between *late arrivals after a breaker version
upgrade* and the *traffic-split restoration decision*:

* every retried borrow report is deduplicated by a stable borrow/report key and
  the dedup ledger is durable SQLite WAL so the count survives process restart;
* each accepted report is evaluated under the catalog version that was active
  when the borrow happened (``borrow_catalog_version``), never under the current
  head version;
* experiments and their version cohorts are evaluated independently;
* already-elapsed cooldown windows are credited even when the evidence arrives
  late, while old-version backfill that still shows dropout risk keeps the
  experiment routed to control;
* the ramp decision and the routing key published to the assigner are produced
  inside one serialized critical section so a concurrent backfill and restore
  can never make traffic splitting adopt a breaker conclusion that does not
  correspond to the dropout evaluation.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from ebook_ab_breaker.dropout_burn_monitor.contracts import BorrowOutcomeRecord

# --- decision actions -------------------------------------------------------
ACTION_RESTORE_SPLIT = "RESTORE_SPLIT"
ACTION_KEEP_BACKFILL_RISK = "KEEP_TRIPPED_BACKFILL_RISK"
ACTION_HOLD_COOLDOWN = "HOLD_COOLDOWN"
ACTION_DEFER_PENDING = "DEFER_PENDING_REPORTS"
ACTION_ALREADY_OPEN = "ALREADY_ROUTING_SPLIT"

# --- human-readable reason codes -------------------------------------------
REASON_READBACK_CLEAN = "READBACK_CLEAN_COOLDOWN_ELAPSED"
REASON_BACKFILL_BREACH = "BACKFILL_LATE_BREACH"
REASON_COOLDOWN_REMAINING = "COOLDOWN_WINDOW_REMAINING"
REASON_PENDING_SLOW_READS = "SLOW_READ_BORROWS_STILL_UNREPORTED"
REASON_ALREADY_RESTORED = "EXPERIMENT_ALREADY_ROUTING_SPLIT"

ERR_BACKFILL_INVALID = "ERR_BACKFILL_INVALID"
ERR_READBACK_STATE = "ERR_READBACK_STATE"


class BackfillReadbackError(ValueError):
    """Domain error for backfill ingestion and read-back ramp decisions."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class BackfillReport:
    """One late borrow outcome plus its idempotency and version attribution."""

    outcome: BorrowOutcomeRecord
    report_key: str | None = None
    borrow_id: str | None = None
    borrow_catalog_version: int | None = None
    borrow_config_hash: str | None = None
    reported_at_ts: int | None = None

    def effective_report_key(self) -> str:
        """Stable idempotency key for retry dedup.

        Precedence: explicit report idempotency key -> explicit borrow id ->
        deterministic fingerprint of the borrow identity fields.  The
        fingerprint intentionally excludes the outcome value so a retried report
        for the same borrow is always collapsed even if transport metadata
        (report timestamp, batch) differs.
        """
        if self.report_key:
            return f"report:{self.report_key}"
        bid = self.borrow_id or self.outcome.borrow_id
        if bid:
            return f"borrow:{bid}"
        material = {
            "experiment_id": self.outcome.experiment_id,
            "reader_id": self.outcome.reader_id,
            "variant_id": self.outcome.variant_id,
            "exposure_ts": self.outcome.exposure_ts,
            "book_id": self.outcome.book_id,
            "borrowed": self.outcome.borrowed,
        }
        from ebook_ab_breaker.core.ebook_wal import canonical_config_hash

        return f"fp:{canonical_config_hash(material)[:32]}"

    def effective_borrow_version(self, batch_default_version: int | None = None) -> int | None:
        version = self.borrow_catalog_version or self.outcome.borrow_catalog_version
        if version is not None:
            return int(version)
        return batch_default_version

    def effective_borrow_hash(self, batch_default_hash: str | None = None) -> str | None:
        return self.borrow_config_hash or self.outcome.borrow_config_hash or batch_default_hash


@dataclass(frozen=True)
class PendingBorrow:
    """A known slow-reading borrow whose chapter-1 outcome has not been reported yet."""

    pending_key: str
    experiment_id: str
    variant_id: str | None = None
    borrow_catalog_version: int | None = None
    borrow_id: str | None = None

    def identity_keys(self) -> tuple[str, ...]:
        keys = [f"pending:{self.pending_key}", self.pending_key]
        if self.borrow_id:
            keys.append(f"borrow:{self.borrow_id}")
        return tuple(dict.fromkeys(keys))


@dataclass(frozen=True)
class BackfillSubmission:
    """A batch of late samples and the clock/pending context for the read-back."""

    layer_id: str
    reports: tuple[BackfillReport, ...] = ()
    batch_id: str | None = None
    submitted_at_ts: int | None = None
    # Number of cooldown windows that have already elapsed outside this call
    # (e.g. wall-clock windows consumed while slow readers were finishing).
    elapsed_cooldown_windows: int = 0
    # Batch-level default attribution for reports that omit their own version.
    source_catalog_version: int | None = None
    source_config_hash: str | None = None
    # Known outstanding slow-read borrows, registered before evaluation.
    pending_borrows: tuple[PendingBorrow, ...] = ()
    # Additional anonymous outstanding counts per experiment (payloads that only
    # carry a count of not-yet-reported slow reads).
    extra_pending_counts: dict[str, int] = field(default_factory=dict)
    # When False, ingest only; the caller decides via evaluate_readback separately.
    decide: bool = True


@dataclass(frozen=True)
class ReadbackPolicy:
    """Decision thresholds for turning backfill evidence into ramp actions."""

    cooldown_windows: int = 3
    # Maximum number of still-unreported slow-read borrows tolerated before a
    # clean read-back may restore the split.  Default 0: incomplete reporting
    # defers full restoration (conservative stop-loss semantics).
    max_pending_unreported: int = 0
    # When True, any backfill cohort with a detected guardrail breach forces the
    # experiment to remain / return to TRIPPED_CONTROL regardless of cooldown.
    block_restore_on_backfill_breach: bool = True


@dataclass(frozen=True)
class BackfillIngestResult:
    """Durable ingestion/dedup outcome for one submission."""

    batch_id: str
    layer_id: str
    submitted_total: int
    accepted_count: int
    duplicate_count: int
    report_keys: tuple[str, ...]
    duplicate_keys: tuple[str, ...]
    resolved_pending_keys: tuple[str, ...]


@dataclass(frozen=True)
class RoutingConclusion:
    """The single breaker conclusion that traffic splitting must adopt."""

    layer_id: str
    experiment_id: str
    breaker_state: str
    routed_to_control: bool
    catalog_version: int
    config_hash: str
    evaluation_digest: str
    action: str
    reason_code: str

    def key_token(self) -> str:
        return f"v{self.catalog_version}:{self.config_hash[:16]}"


@dataclass(frozen=True)
class ReadbackRampDecision:
    """Per-experiment read-back decision derived from versioned backfill cohorts."""

    experiment_id: str
    layer_id: str
    action: str
    reason_code: str
    previous_breaker_state: str
    breaker_state: str
    cooldown_remaining: int
    pending_total: int
    pending_remaining: int
    unique_report_count: int
    cohort_versions: tuple[int | None, ...]
    cohort_report_count: int
    backfill_breach: bool
    risk_trip_reason: str | None
    evaluation_digest: str
    routing: RoutingConclusion
    decision_id: int | None = None
    decided_at_utc: str = ""
    diagnostics: tuple[str, ...] = ()


@dataclass(frozen=True)
class ReadbackProcessResult:
    """Result of submitting a backfill batch and applying read-back decisions."""

    ingest: BackfillIngestResult
    decisions: tuple[ReadbackRampDecision, ...]
    propagation: dict[str, object]
    state_dir: str
