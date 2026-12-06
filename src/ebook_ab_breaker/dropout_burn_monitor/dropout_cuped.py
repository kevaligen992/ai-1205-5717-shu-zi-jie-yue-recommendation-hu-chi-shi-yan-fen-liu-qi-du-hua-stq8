"""Welford online variance, leakage-free CUPED covariate extraction, and safe bucket metrics."""

from __future__ import annotations

import math
from typing import Iterable, Sequence

from .contracts import (
    BUCKET_ALL_DROPOUT,
    BUCKET_ALL_RETAINED,
    BUCKET_EMPTY_EXPOSURE,
    BUCKET_OK,
    BUCKET_ZERO_BORROW,
    DIAG_CUPED_ACTIVE,
    DIAG_CUPED_INSUFFICIENT_BASELINE,
    DIAG_CUPED_ZERO_PRE_VARIANCE,
    DIAG_LEAKAGE_FILTERED_POST_EVENTS,
    BorrowOutcomeRecord,
    CupedBaselineStats,
    ExperimentDropoutReport,
    ReaderHistoryEvent,
    VariantDropoutMetrics,
)


class WelfordAccumulator:
    """Single-pass numerically stable Welford variance accumulator."""

    def __init__(self) -> None:
        self.count: int = 0
        self.mean: float = 0.0
        self._m2: float = 0.0

    def update(self, value: float) -> None:
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        delta2 = value - self.mean
        self._m2 += delta * delta2

    def variance(self, ddof: int = 1) -> float:
        if self.count <= ddof:
            return 0.0
        raw = self._m2 / (self.count - ddof)
        return raw if raw > 0.0 else 0.0

    def std(self, ddof: int = 1, eps: float = 1e-12) -> float:
        return math.sqrt(self.variance(ddof=ddof) + eps)


class WelfordPairAccumulator:
    """Single-pass centered Welford accumulator for joint (X, Y) variance and covariance."""

    def __init__(self) -> None:
        self.count: int = 0
        self.mean_x: float = 0.0
        self.mean_y: float = 0.0
        self._m2_x: float = 0.0
        self._m2_y: float = 0.0
        self._c_xy: float = 0.0

    def update(self, x: float, y: float) -> None:
        self.count += 1
        dx = x - self.mean_x
        dy = y - self.mean_y
        self.mean_x += dx / self.count
        self.mean_y += dy / self.count
        dx2 = x - self.mean_x
        dy2 = y - self.mean_y
        self._m2_x += dx * dx2
        self._m2_y += dy * dy2
        self._c_xy += dx * dy2

    def var_x(self, ddof: int = 1) -> float:
        if self.count <= ddof:
            return 0.0
        v = self._m2_x / (self.count - ddof)
        return v if v > 0.0 else 0.0

    def var_y(self, ddof: int = 1) -> float:
        if self.count <= ddof:
            return 0.0
        v = self._m2_y / (self.count - ddof)
        return v if v > 0.0 else 0.0

    def cov_xy(self, ddof: int = 1) -> float:
        if self.count <= ddof:
            return 0.0
        return self._c_xy / (self.count - ddof)


def extract_pre_experiment_covariate(
    history_events: Sequence[ReaderHistoryEvent],
    exposure_ts: int,
    fallback_prior: float = 0.5,
) -> tuple[float, int]:
    """Compute pre-experiment completion score strictly before exposure_ts.

    Events at event_ts >= exposure_ts are discarded as post-exposure leakage.
    Returns (pre_completion_score, filtered_post_count).
    """
    pre_acc = WelfordAccumulator()
    filtered_count = 0
    for ev in history_events:
        if ev.event_ts < exposure_ts:
            clamped = min(1.0, max(0.0, float(ev.chapter_completion_rate)))
            pre_acc.update(clamped)
        else:
            filtered_count += 1
    if pre_acc.count == 0:
        return fallback_prior, filtered_count
    return pre_acc.mean, filtered_count


def wilson_interval(successes: int, trials: int, z: float = 1.959963984540054) -> tuple[float, float]:
    """Compute safe Wilson score interval for degenerate proportions including 0/0, 0/N, N/N."""
    if trials <= 0:
        return 0.0, 1.0
    p = successes / trials
    z2 = z * z
    denom = 1.0 + z2 / trials
    center = (p + z2 / (2.0 * trials)) / denom
    margin = (z * math.sqrt(max(0.0, (p * (1.0 - p) + z2 / (4.0 * trials)) / trials))) / denom
    return max(0.0, center - margin), min(1.0, center + margin)


def normal_upper_tail_p(z_score: float) -> float:
    """Compute one-sided P(Z >= z_score) for standard normal via complementary error function."""
    return 0.5 * math.erfc(z_score / math.sqrt(2.0))


def fit_cuped_baseline(
    control_records: Iterable[BorrowOutcomeRecord],
    experiment_id: str,
    catalog_version: int,
    config_hash: str,
    eps: float = 1e-9,
    min_samples: int = 5,
) -> CupedBaselineStats:
    """Fit CUPED regression theta strictly on pre-experiment covariates of control borrows."""
    pair_acc = WelfordPairAccumulator()
    total_filtered = 0

    for rec in control_records:
        if not rec.is_control:
            continue
        x_val, filtered = extract_pre_experiment_covariate(rec.history_events, rec.exposure_ts)
        total_filtered += filtered
        if not rec.borrowed:
            continue
        # Higher pre-experiment completion typically inversely correlates with chapter-1 dropout.
        y_val = 1.0 if rec.chapter1_dropout else 0.0
        pair_acc.update(x_val, y_val)

    var_x = pair_acc.var_x(ddof=1)
    var_y = pair_acc.var_y(ddof=1)
    cov_xy = pair_acc.cov_xy(ddof=1)

    if pair_acc.count < min_samples:
        return CupedBaselineStats(
            experiment_id=experiment_id,
            catalog_version=catalog_version,
            config_hash=config_hash,
            sample_count=pair_acc.count,
            pre_cov_mean=pair_acc.mean_x,
            pre_cov_variance=var_x,
            outcome_mean=pair_acc.mean_y,
            outcome_variance=var_y,
            covariance_xy=cov_xy,
            theta=0.0,
            filtered_post_events_count=total_filtered,
            diagnostic_code=DIAG_CUPED_INSUFFICIENT_BASELINE,
        )

    if var_x <= eps:
        return CupedBaselineStats(
            experiment_id=experiment_id,
            catalog_version=catalog_version,
            config_hash=config_hash,
            sample_count=pair_acc.count,
            pre_cov_mean=pair_acc.mean_x,
            pre_cov_variance=var_x,
            outcome_mean=pair_acc.mean_y,
            outcome_variance=var_y,
            covariance_xy=cov_xy,
            theta=0.0,
            filtered_post_events_count=total_filtered,
            diagnostic_code=DIAG_CUPED_ZERO_PRE_VARIANCE,
        )

    theta = cov_xy / (var_x + eps)
    return CupedBaselineStats(
        experiment_id=experiment_id,
        catalog_version=catalog_version,
        config_hash=config_hash,
        sample_count=pair_acc.count,
        pre_cov_mean=pair_acc.mean_x,
        pre_cov_variance=var_x,
        outcome_mean=pair_acc.mean_y,
        outcome_variance=var_y,
        covariance_xy=cov_xy,
        theta=theta,
        filtered_post_events_count=total_filtered,
        diagnostic_code=DIAG_CUPED_ACTIVE,
    )


def evaluate_variant_bucket(
    experiment_id: str,
    variant_id: str,
    is_control: bool,
    records: Sequence[BorrowOutcomeRecord],
    baseline: CupedBaselineStats,
) -> VariantDropoutMetrics:
    """Compute raw and CUPED-adjusted chapter-1 dropout metrics safely on degenerate buckets."""
    exposure_count = len(records)
    if exposure_count == 0:
        return VariantDropoutMetrics(
            experiment_id=experiment_id,
            variant_id=variant_id,
            is_control=is_control,
            exposure_count=0,
            borrow_count=0,
            dropout_count=0,
            raw_dropout_rate=0.0,
            cuped_dropout_rate=0.0,
            raw_variance=0.0,
            cuped_variance=0.0,
            variance_reduction_ratio=0.0,
            wilson_lower=0.0,
            wilson_upper=1.0,
            bucket_status=BUCKET_EMPTY_EXPOSURE,
            filtered_post_events=0,
        )

    raw_acc = WelfordAccumulator()
    cuped_acc = WelfordAccumulator()
    borrow_count = 0
    dropout_count = 0
    filtered_total = 0

    for rec in records:
        x_val, filtered = extract_pre_experiment_covariate(rec.history_events, rec.exposure_ts)
        filtered_total += filtered
        if not rec.borrowed:
            continue
        borrow_count += 1
        y_raw = 1.0 if rec.chapter1_dropout else 0.0
        if rec.chapter1_dropout:
            dropout_count += 1
        y_cuped = y_raw - baseline.theta * (x_val - baseline.pre_cov_mean)
        raw_acc.update(y_raw)
        cuped_acc.update(y_cuped)

    if borrow_count == 0:
        return VariantDropoutMetrics(
            experiment_id=experiment_id,
            variant_id=variant_id,
            is_control=is_control,
            exposure_count=exposure_count,
            borrow_count=0,
            dropout_count=0,
            raw_dropout_rate=0.0,
            cuped_dropout_rate=0.0,
            raw_variance=0.0,
            cuped_variance=0.0,
            variance_reduction_ratio=0.0,
            wilson_lower=0.0,
            wilson_upper=1.0,
            bucket_status=BUCKET_ZERO_BORROW,
            filtered_post_events=filtered_total,
        )

    raw_rate = dropout_count / borrow_count
    w_low, w_high = wilson_interval(dropout_count, borrow_count)
    raw_var = raw_acc.variance(ddof=1)
    cuped_var = cuped_acc.variance(ddof=1)
    if raw_var > 1e-15:
        vrr = max(0.0, min(1.0, (raw_var - cuped_var) / raw_var))
    else:
        vrr = 0.0

    if dropout_count == borrow_count:
        status = BUCKET_ALL_DROPOUT
    elif dropout_count == 0:
        status = BUCKET_ALL_RETAINED
    else:
        status = BUCKET_OK

    return VariantDropoutMetrics(
        experiment_id=experiment_id,
        variant_id=variant_id,
        is_control=is_control,
        exposure_count=exposure_count,
        borrow_count=borrow_count,
        dropout_count=dropout_count,
        raw_dropout_rate=raw_rate,
        cuped_dropout_rate=cuped_acc.mean,
        raw_variance=raw_var,
        cuped_variance=cuped_var,
        variance_reduction_ratio=vrr,
        wilson_lower=w_low,
        wilson_upper=w_high,
        bucket_status=status,
        filtered_post_events=filtered_total,
    )


def evaluate_experiment_dropout(
    experiment_id: str,
    records: Sequence[BorrowOutcomeRecord],
    catalog_version: int,
    config_hash: str,
    frozen_baseline: CupedBaselineStats | None = None,
    eps: float = 1e-9,
    min_sample_size: int = 20,
    dropout_lift_trip_threshold: float = 0.04,
    z_trip_threshold: float = 2.3263478740408408,
) -> ExperimentDropoutReport:
    """Evaluate treatment vs control chapter-1 dropout lift using CUPED."""
    exp_records = [r for r in records if r.experiment_id == experiment_id]
    control_records = [r for r in exp_records if r.is_control]
    treatment_records = [r for r in exp_records if not r.is_control]

    ctrl_vid = control_records[0].variant_id if control_records else "control"
    treat_vid = treatment_records[0].variant_id if treatment_records else "treatment"

    baseline = frozen_baseline or fit_cuped_baseline(
        control_records=control_records,
        experiment_id=experiment_id,
        catalog_version=catalog_version,
        config_hash=config_hash,
        eps=eps,
        min_samples=min(min_sample_size, 5),
    )

    ctrl_metrics = evaluate_variant_bucket(experiment_id, ctrl_vid, True, control_records, baseline)
    treat_metrics = evaluate_variant_bucket(experiment_id, treat_vid, False, treatment_records, baseline)

    diagnostics: list[str] = [baseline.diagnostic_code, ctrl_metrics.bucket_status, treat_metrics.bucket_status]
    if (ctrl_metrics.filtered_post_events + treat_metrics.filtered_post_events) > 0:
        diagnostics.append(DIAG_LEAKAGE_FILTERED_POST_EVENTS)

    raw_lift = treat_metrics.raw_dropout_rate - ctrl_metrics.raw_dropout_rate
    cuped_lift = treat_metrics.cuped_dropout_rate - ctrl_metrics.cuped_dropout_rate

    if ctrl_metrics.borrow_count == 0 or treat_metrics.borrow_count == 0:
        cuped_se = 0.0
        z_score = 0.0
        p_val = 1.0
        breach = False
    else:
        se_sq = (
            (ctrl_metrics.cuped_variance / ctrl_metrics.borrow_count)
            + (treat_metrics.cuped_variance / treat_metrics.borrow_count)
        )
        # Regularize degenerate zero variance (e.g. all-dropout vs all-retained) via Wilson half-width floor.
        if se_sq <= eps:
            ctrl_se = max(0.0, (ctrl_metrics.wilson_upper - ctrl_metrics.wilson_lower) / 3.92)
            treat_se = max(0.0, (treat_metrics.wilson_upper - treat_metrics.wilson_lower) / 3.92)
            se_sq = max(eps, ctrl_se * ctrl_se + treat_se * treat_se)
        cuped_se = math.sqrt(se_sq)
        z_score = cuped_lift / cuped_se
        p_val = normal_upper_tail_p(z_score)
        enough_samples = min(ctrl_metrics.borrow_count, treat_metrics.borrow_count) >= min_sample_size
        breach = enough_samples and (cuped_lift >= dropout_lift_trip_threshold) and (z_score >= z_trip_threshold)

    return ExperimentDropoutReport(
        experiment_id=experiment_id,
        control_variant_id=ctrl_vid,
        treatment_variant_id=treat_vid,
        catalog_version=catalog_version,
        config_hash=config_hash,
        control_metrics=ctrl_metrics,
        treatment_metrics=treat_metrics,
        cuped_baseline=baseline,
        raw_lift=raw_lift,
        cuped_lift=cuped_lift,
        cuped_se=cuped_se,
        z_score=z_score,
        p_value_one_sided=p_val,
        breach_detected=breach,
        diagnostic_codes=tuple(dict.fromkeys(diagnostics)),
    )
