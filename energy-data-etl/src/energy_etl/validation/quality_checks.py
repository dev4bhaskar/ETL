"""Data quality validation checks before loading clean PostgreSQL tables."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from energy_etl.validation.schemas import REQUIRED_COLUMNS, WEATHER_METRIC_BOUNDS


@dataclass(frozen=True)
class ValidationReport:
    """Result of validating clean records prior to database loading."""

    valid_records: list[dict[str, Any]]
    rejected_count: int
    rejection_reasons: list[str]


def _has_required_fields(record: dict[str, Any], required: tuple[str, ...]) -> bool:
    return all(record.get(col) is not None for col in required)


def _passes_domain_rules(dataset: str, record: dict[str, Any]) -> str | None:
    value = float(record["measurement_value"])

    if dataset == "weather":
        metric = record.get("metric_name")
        bounds = WEATHER_METRIC_BOUNDS.get(str(metric))
        if bounds and not (bounds[0] <= value <= bounds[1]):
            return f"weather {metric}={value} outside bounds {bounds}"

    if dataset == "water_measurements":
        if record.get("parameter_code") == "00060" and value < 0:
            return f"negative streamflow value={value}"

    return None


def validate_records(
    dataset: str,
    records: Sequence[dict[str, Any]],
) -> ValidationReport:
    """Filter out invalid records while recording clear rejection reasons."""
    required = REQUIRED_COLUMNS.get(dataset)
    if required is None:
        raise ValueError(f"Unknown dataset '{dataset}' for validation.")

    valid: list[dict[str, Any]] = []
    reasons: list[str] = []

    for record in records:
        if not _has_required_fields(record, required):
            reasons.append(f"missing required field in {record.get('source_record_id')}")
            continue
        reason = _passes_domain_rules(dataset, record)
        if reason:
            reasons.append(f"{record.get('source_record_id')}: {reason}")
            continue
        valid.append(record)

    return ValidationReport(
        valid_records=valid,
        rejected_count=len(reasons),
        rejection_reasons=reasons,
    )
