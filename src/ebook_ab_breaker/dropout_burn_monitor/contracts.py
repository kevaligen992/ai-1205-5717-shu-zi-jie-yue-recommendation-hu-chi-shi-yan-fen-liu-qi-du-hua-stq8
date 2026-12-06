"""Data contracts and diagnostic codes for chapter-1 dropout monitoring and CUPED."""

from __future__ import annotations

from dataclasses import dataclass, field

BUCKET_OK = "BUCKET_OK"
BUCKET_EMPTY_EXPOSURE = "BUCKET_EMPTY_EXPOSURE"
BUCKET_ZERO_BORROW = "BUCKET_ZERO_BORROW"
BUCKET_ALL_DROPOUT = "BUCKET_ALL_DROPOUT"
BUCKET_ALL_RETAINED = "BUCKET_ALL_RETAINED"

DIAG_CUPED_ACTIVE = "CUPED_ACTIVE"
DIAG_CUPED_ZERO_PRE_VARIANCE = "CUPED_ZERO_PRE_VARIANCE"
DIAG_CUPED_INSUFFICIENT_BASELINE = "CUPED_INSUFFICIENT_BASELINE"
DIAG_LEAKAGE_FILTERED_POST_EVENTS = "LEAKAGE_FILTERED_POST_EVENTS"

ERR_STALE_MONITOR_CACHE = "ERR_STALE_MONITOR_CACHE"


class DropoutMonitorError(ValueError):
    """Domain error for dropout monitoring and CUPED evaluation."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class ReaderHistoryEvent:
    """Historical reading completion event used to compute pre-experiment covariates."""

    reader_id: str
    event_ts: int
    chapter_completion_rate: float


@dataclass(frozen=True)
class BorrowOutcomeRecord:
    """Single reader exposure -> booklist borrow -> chapter-1 dropout observation.

    The trailing ``*_metadata`` fields are optional transport/attribution data used by
    late-sample backfill (补报) after a circuit-breaker version upgrade.  They never
    change the CUPED statistics of the real-time path and default to ``None`` so
    existing positional constructions remain valid.
    """

    reader_id: str
    experiment_id: str
    variant_id: str
    is_control: bool
    exposure_ts: int
    borrowed: bool
    chapter1_dropout: bool
    history_events: tuple[ReaderHistoryEvent, ...] = field(default_factory=tuple)
    # Stable identity of the underlying borrow, used for retry idempotency.
    borrow_id: str | None = None
    book_id: str | None = None
    # Catalog version / config hash in effect when the borrow occurred (the version
    # a late backfill sample must be attributed to), not the version at report time.
    borrow_catalog_version: int | None = None
    borrow_config_hash: str | None = None
    # Wall/ logical timestamp at which the outcome was reported (late arrival marker).
    report_ts: int | None = None


@dataclass(frozen=True)
class CupedBaselineStats:
    """Frozen pre-experiment CUPED baseline statistics keyed by config version."""

    experiment_id: str
    catalog_version: int
    config_hash: str
    sample_count: int
    pre_cov_mean: float
    pre_cov_variance: float
    outcome_mean: float
    outcome_variance: float
    covariance_xy: float
    theta: float
    filtered_post_events_count: int
    diagnostic_code: str


@dataclass(frozen=True)
class VariantDropoutMetrics:
    """Guardrail statistics for a single variant bucket."""

    experiment_id: str
    variant_id: str
    is_control: bool
    exposure_count: int
    borrow_count: int
    dropout_count: int
    raw_dropout_rate: float
    cuped_dropout_rate: float
    raw_variance: float
    cuped_variance: float
    variance_reduction_ratio: float
    wilson_lower: float
    wilson_upper: float
    bucket_status: str
    filtered_post_events: int


@dataclass(frozen=True)
class ExperimentDropoutReport:
    """Treatment-vs-control chapter-1 dropout guardrail report."""

    experiment_id: str
    control_variant_id: str
    treatment_variant_id: str
    catalog_version: int
    config_hash: str
    control_metrics: VariantDropoutMetrics
    treatment_metrics: VariantDropoutMetrics
    cuped_baseline: CupedBaselineStats
    raw_lift: float
    cuped_lift: float
    cuped_se: float
    z_score: float
    p_value_one_sided: float
    breach_detected: bool
    diagnostic_codes: tuple[str, ...]
