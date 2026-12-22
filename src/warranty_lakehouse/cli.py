"""Command line entry point: generate source data and run the nightly load."""

import argparse
import logging
import os
import sys
from collections import Counter
from pathlib import Path

from warranty_lakehouse.generator import DEFAULT_SEED, simulate, write_batch
from warranty_lakehouse.quality.report import render_reconciliation_text, write_report
from warranty_lakehouse.quality.results import RunSummary

EXIT_GATE_FAILED = 2


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="warranty-lakehouse", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    generate = commands.add_parser("generate", help="write one batch of synthetic source data")
    generate.add_argument("--out", type=Path, default=Path("data"))
    generate.add_argument("--batch", type=int, choices=(1, 2, 3), required=True)
    generate.add_argument("--seed", type=int, default=DEFAULT_SEED)

    nightly = commands.add_parser("nightly", help="run the nightly load end to end")
    nightly.add_argument("--landing", default="data/landing", help="folder of source extracts")
    nightly.add_argument("--tables", default="data/lakehouse/Tables", help="Delta tables root")
    nightly.add_argument("--report-dir", type=Path, default=Path("reports"))
    nightly.add_argument("--lookback-minutes", type=int, default=30)
    nightly.add_argument(
        "--claims-source",
        choices=("files", "jdbc"),
        default="files",
        help="read the claims database from CSV snapshots, or from SQL Server using "
        "CLAIMS_DB_URL, CLAIMS_DB_USER and CLAIMS_DB_PASSWORD",
    )
    return parser


def _generate(args: argparse.Namespace) -> int:
    batch = simulate(args.seed)[args.batch - 1]
    write_batch(batch, args.out)
    defects = Counter(defect.kind for defect in batch.defects)
    planted = ", ".join(f"{count} {kind}" for kind, count in sorted(defects.items()))
    print(f"Batch {batch.number} ({batch.extract_date}) written to {args.out}")
    print(f"Deliberate defects: {planted}")
    return 0


def _print_summary(summary: RunSummary, claims_source: str) -> None:
    print(f"\nRun {summary.run_id}: {summary.mode}, claims source: {claims_source}")
    print("\nReconciliation summary")
    print(render_reconciliation_text(summary.reconciliations))
    for rule in summary.rules:
        if not rule.passed:
            print(f"\n{rule.severity.value.upper()}: {rule.rule} ({rule.failed_rows} rows)")
            print(f"  sample: {rule.sample}")
    print(f"\nResult: {'PASSED' if summary.passed else 'FAILED, the quality gate stopped the run'}")


def _nightly(args: argparse.Namespace) -> int:
    # Imported here so `generate` works on a machine without Java and PySpark.
    from warranty_lakehouse.bronze.claims_source import (
        ClaimsSource,
        FileClaimsSource,
        JdbcClaimsSource,
    )
    from warranty_lakehouse.config import Settings
    from warranty_lakehouse.pipeline import run_nightly
    from warranty_lakehouse.session import local_session

    spark = local_session()
    spark.sparkContext.setLogLevel("ERROR")
    source: ClaimsSource
    if args.claims_source == "jdbc":
        env = os.environ
        source = JdbcClaimsSource(
            spark, env["CLAIMS_DB_URL"], env["CLAIMS_DB_USER"], env["CLAIMS_DB_PASSWORD"]
        )
    else:
        source = FileClaimsSource(spark, f"{args.landing}/claimsdb")

    settings = Settings(args.landing, args.tables, args.lookback_minutes)
    summary = run_nightly(spark, settings, source)
    spark.stop()

    _print_summary(summary, source.description)
    print(f"Report: {write_report(summary, args.report_dir)}")
    return 0 if summary.passed else EXIT_GATE_FAILED


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = _parser().parse_args(argv)
    return _generate(args) if args.command == "generate" else _nightly(args)


if __name__ == "__main__":
    sys.exit(main())
