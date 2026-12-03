"""CLI entrypoint for running the multi-source energy ETL pipeline."""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from energy_etl.config.logging_config import setup_logging
from energy_etl.config.settings import get_settings
from energy_etl.execution.runner import SourceName, run_pipelines
from energy_etl.monitoring.metrics import summarize_results


def build_parser() -> argparse.ArgumentParser:
    """Build command-line arguments for manual ETL runs."""
    parser = argparse.ArgumentParser(description="Run the multi-source energy ETL pipeline.")
    parser.add_argument(
        "--source",
        choices=("all", "eia", "weather", "usgs"),
        default="all",
        help="Which public data source pipeline to execute (default: all).",
    )
    parser.add_argument(
        "--lookback-hours",
        type=int,
        default=None,
        help="Hours of history/overlap to query (defaults to DEFAULT_LOOKBACK_HOURS).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Parse CLI args, run pipelines, and print a concise summary."""
    args = build_parser().parse_args(argv)
    settings = get_settings()
    setup_logging(settings.log_level)

    source: SourceName = args.source
    results = run_pipelines(source=source, lookback_hours=args.lookback_hours, settings=settings)
    summary = summarize_results(results)
    print(f"ETL Summary ({source}): {summary}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
