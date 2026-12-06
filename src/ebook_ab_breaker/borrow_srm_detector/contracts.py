"""Data contracts and diagnostic codes for Sample Ratio Mismatch (SRM) detection."""

from __future__ import annotations

from dataclasses import dataclass

SRM_OK = "SRM_OK"
SRM_MISMATCH_DETECTED = "SRM_MISMATCH_DETECTED"
SRM_INSUFFICIENT_OBSERVATIONS = "SRM_INSUFFICIENT_OBSERVATIONS"
SRM_DEGENERATE_SINGLE_VARIANT = "SRM_DEGENERATE_SINGLE_VARIANT"

ERR_INVALID_EXPECTED_WEIGHTS = "ERR_INVALID_EXPECTED_WEIGHTS"
ERR_NEGATIVE_OBSERVATION = "ERR_NEGATIVE_OBSERVATION"


class SrmDetectorError(ValueError):
    """Domain error raised on invalid SRM inputs."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class VariantTrafficObservation:
    """Observed exposure count and expected allocation weight for one variant."""

    variant_id: str
    observed_count: int
    expected_slot_weight: float


@dataclass(frozen=True)
class SrmCheckResult:
    """Chi-square and G-test Sample Ratio Mismatch report."""

    experiment_id: str
    total_observed: int
    degrees_of_freedom: int
    chi_square_stat: float
    g_test_stat: float
    p_value: float
    g_test_p_value: float
    alpha: float
    srm_detected: bool
    status_code: str
    expected_ratios: dict[str, float]
    observed_ratios: dict[str, float]
    max_log_odds_deviation: float
