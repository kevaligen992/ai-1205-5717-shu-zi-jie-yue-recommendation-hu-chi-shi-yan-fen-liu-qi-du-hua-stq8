"""LogSumExp-stabilized multinomial normalization and chi-square incomplete gamma tail."""

from __future__ import annotations

import math
from typing import Sequence

from .contracts import (
    ERR_INVALID_EXPECTED_WEIGHTS,
    ERR_NEGATIVE_OBSERVATION,
    SRM_DEGENERATE_SINGLE_VARIANT,
    SRM_INSUFFICIENT_OBSERVATIONS,
    SRM_MISMATCH_DETECTED,
    SRM_OK,
    SrmCheckResult,
    SrmDetectorError,
    VariantTrafficObservation,
)


def stable_log_sum_exp(logits: Sequence[float]) -> float:
    """Compute log(sum(exp(x))) with max-shift stabilization against ±500 overflow/underflow."""
    if not logits:
        return float("-inf")
    max_val = max(logits)
    if math.isinf(max_val):
        return max_val
    acc = 0.0
    for x in logits:
        acc += math.exp(x - max_val)
    return max_val + math.log(acc)


def stable_softmax(logits: Sequence[float]) -> tuple[float, ...]:
    """Compute numerically stable softmax probabilities for arbitrary logit scales."""
    if not logits:
        return ()
    lse = stable_log_sum_exp(logits)
    probs = tuple(math.exp(x - lse) for x in logits)
    total = sum(probs)
    if total <= 0.0 or not math.isfinite(total):
        n = len(logits)
        return tuple(1.0 / n for _ in logits)
    return tuple(p / total for p in probs)


def _gamma_inc_series(a: float, x: float, max_iter: int = 1000, eps: float = 1e-14) -> float:
    """Regularized lower incomplete gamma P(a, x) via power series (used when x < a + 1)."""
    if x <= 0.0:
        return 0.0
    ap = a
    term = 1.0 / a
    total = term
    for _ in range(max_iter):
        ap += 1.0
        term *= x / ap
        total += term
        if abs(term) <= abs(total) * eps:
            break
    log_prefactor = -x + a * math.log(x) - math.lgamma(a)
    if log_prefactor < -745.0:
        return 0.0
    return min(1.0, max(0.0, total * math.exp(log_prefactor)))


def _gamma_inc_cf(a: float, x: float, max_iter: int = 1000, eps: float = 1e-14) -> float:
    """Regularized upper incomplete gamma Q(a, x) via modified Lentz continued fraction (x >= a + 1)."""
    tiny = 1e-300
    b = x + 1.0 - a
    c = 1.0 / tiny
    d = 1.0 / b if abs(b) > tiny else 1.0 / tiny
    h = d
    for i in range(1, max_iter + 1):
        an = -i * (i - a)
        b += 2.0
        d = an * d + b
        if abs(d) < tiny:
            d = tiny
        c = b + an / c
        if abs(c) < tiny:
            c = tiny
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) <= eps:
            break
    log_prefactor = -x + a * math.log(x) - math.lgamma(a)
    if log_prefactor < -745.0:
        return 0.0
    return min(1.0, max(0.0, h * math.exp(log_prefactor)))


def chi_square_upper_tail_p(chi2_stat: float, df: int) -> float:
    """Compute P(X^2 >= chi2_stat) = Q(df/2, chi2_stat/2) without overflow or underflow."""
    if df <= 0:
        return 1.0
    if chi2_stat <= 0.0:
        return 1.0
    a = 0.5 * df
    x = 0.5 * chi2_stat
    if x < a + 1.0:
        return max(0.0, min(1.0, 1.0 - _gamma_inc_series(a, x)))
    return max(0.0, min(1.0, _gamma_inc_cf(a, x)))


def evaluate_srm(
    experiment_id: str,
    observations: Sequence[VariantTrafficObservation],
    alpha: float = 0.001,
    min_total_observations: int = 50,
) -> SrmCheckResult:
    """Evaluate Sample Ratio Mismatch using Pearson chi-square and G-test."""
    if not observations:
        raise SrmDetectorError(ERR_INVALID_EXPECTED_WEIGHTS, f"No variant observations for {experiment_id}")

    for obs in observations:
        if obs.observed_count < 0:
            raise SrmDetectorError(
                ERR_NEGATIVE_OBSERVATION,
                f"Negative count {obs.observed_count} for variant {obs.variant_id}",
            )
        if obs.expected_slot_weight <= 0.0 or not math.isfinite(obs.expected_slot_weight):
            raise SrmDetectorError(
                ERR_INVALID_EXPECTED_WEIGHTS,
                f"Invalid expected weight {obs.expected_slot_weight} for variant {obs.variant_id}",
            )

    total_weight = sum(obs.expected_slot_weight for obs in observations)
    total_obs = sum(obs.observed_count for obs in observations)
    expected_ratios = {obs.variant_id: obs.expected_slot_weight / total_weight for obs in observations}

    if len(observations) < 2:
        obs_ratios = {obs.variant_id: (1.0 if total_obs > 0 else 0.0) for obs in observations}
        return SrmCheckResult(
            experiment_id=experiment_id,
            total_observed=total_obs,
            degrees_of_freedom=0,
            chi_square_stat=0.0,
            g_test_stat=0.0,
            p_value=1.0,
            g_test_p_value=1.0,
            alpha=alpha,
            srm_detected=False,
            status_code=SRM_DEGENERATE_SINGLE_VARIANT,
            expected_ratios=expected_ratios,
            observed_ratios=obs_ratios,
            max_log_odds_deviation=0.0,
        )

    if total_obs < min_total_observations:
        obs_ratios = {
            obs.variant_id: (obs.observed_count / total_obs if total_obs > 0 else 0.0)
            for obs in observations
        }
        return SrmCheckResult(
            experiment_id=experiment_id,
            total_observed=total_obs,
            degrees_of_freedom=len(observations) - 1,
            chi_square_stat=0.0,
            g_test_stat=0.0,
            p_value=1.0,
            g_test_p_value=1.0,
            alpha=alpha,
            srm_detected=False,
            status_code=SRM_INSUFFICIENT_OBSERVATIONS,
            expected_ratios=expected_ratios,
            observed_ratios=obs_ratios,
            max_log_odds_deviation=0.0,
        )

    chi2 = 0.0
    g_stat = 0.0
    obs_ratios: dict[str, float] = {}
    log_odds_devs: list[float] = []

    # Stabilize log-odds comparison via smoothed probabilities to prevent log(0) on empty arm.
    eps = 1e-12
    for obs in observations:
        p_exp = expected_ratios[obs.variant_id]
        expected_cnt = total_obs * p_exp
        diff = obs.observed_count - expected_cnt
        chi2 += (diff * diff) / expected_cnt

        p_obs = obs.observed_count / total_obs
        obs_ratios[obs.variant_id] = p_obs
        if obs.observed_count > 0:
            g_stat += 2.0 * obs.observed_count * math.log(obs.observed_count / expected_cnt)
        p_obs_smooth = min(1.0 - eps, max(eps, p_obs))
        p_exp_smooth = min(1.0 - eps, max(eps, p_exp))
        logit_obs = math.log(p_obs_smooth / (1.0 - p_obs_smooth))
        logit_exp = math.log(p_exp_smooth / (1.0 - p_exp_smooth))
        log_odds_devs.append(abs(logit_obs - logit_exp))

    df = len(observations) - 1
    p_chi2 = chi_square_upper_tail_p(chi2, df)
    p_gtest = chi_square_upper_tail_p(g_stat, df)
    srm_flag = p_chi2 < alpha
    status = SRM_MISMATCH_DETECTED if srm_flag else SRM_OK

    return SrmCheckResult(
        experiment_id=experiment_id,
        total_observed=total_obs,
        degrees_of_freedom=df,
        chi_square_stat=chi2,
        g_test_stat=g_stat,
        p_value=p_chi2,
        g_test_p_value=p_gtest,
        alpha=alpha,
        srm_detected=srm_flag,
        status_code=status,
        expected_ratios=expected_ratios,
        observed_ratios=obs_ratios,
        max_log_odds_deviation=max(log_odds_devs) if log_odds_devs else 0.0,
    )
