"""Lightweight pipeline run metrics formatting."""

from __future__ import annotations

from collections.abc import Sequence

from energy_etl.pipelines import PipelineResult


def summarize_results(results: Sequence[PipelineResult]) -> dict[str, int]:
    """Aggregate extracted, inserted, clean-loaded, and rejected counts across runs."""
    return {
        "sources_run": len(results),
        "raw_extracted": sum(r.raw_extracted for r in results),
        "raw_inserted": sum(r.raw_inserted for r in results),
        "clean_loaded": sum(r.clean_loaded for r in results),
        "rejected_count": sum(r.rejected_count for r in results),
    }
