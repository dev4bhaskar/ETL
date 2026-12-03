"""Shared Pandas transformation utilities."""

from __future__ import annotations

from typing import Any

import pandas as pd


def normalize_numeric_dataframe(
    rows: list[dict[str, Any]],
    natural_key_cols: list[str],
    value_col: str = "measurement_value",
    timestamp_col: str = "observed_at",
) -> pd.DataFrame:
    """Convert raw extracted dicts into a deduplicated, typed, UTC-normalized DataFrame."""
    if not rows:
        return pd.DataFrame()

    df = pd.DataFrame(rows)
    df[timestamp_col] = pd.to_datetime(df[timestamp_col], utc=True, errors="coerce")
    df[value_col] = pd.to_numeric(df[value_col], errors="coerce")
    df = df.dropna(subset=[timestamp_col, value_col]).copy()
    if df.empty:
        return df

    df = df.sort_values(timestamp_col).drop_duplicates(subset=natural_key_cols, keep="last")
    return df.reset_index(drop=True)


def dataframe_to_records(df: pd.DataFrame) -> list[dict[str, Any]]:
    """Convert a DataFrame into PostgreSQL-ready dicts with Python UTC datetimes."""
    if df.empty:
        return []
    records: list[dict[str, Any]] = []
    for row in df.to_dict(orient="records"):
        cleaned: dict[str, Any] = {}
        for key, value in row.items():
            if isinstance(value, pd.Timestamp):
                cleaned[key] = value.to_pydatetime()
            elif pd.isna(value):
                cleaned[key] = None
            else:
                cleaned[key] = value
        records.append(cleaned)
    return records
