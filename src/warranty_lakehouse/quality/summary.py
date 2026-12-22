"""Read back everything a run logged, for the report."""

from pyspark.sql import functions as F

from warranty_lakehouse.quality.results import (
    LoadRecord,
    QuarantineCount,
    Reconciliation,
    RuleResult,
    RunSummary,
)
from warranty_lakehouse.quality.rules import Severity
from warranty_lakehouse.run import RunContext
from warranty_lakehouse.tables import (
    EXTRACT_CONTROL,
    QUALITY_RESULT,
    QUARANTINE,
    RECONCILIATION,
    RUN_LOG,
)


def load_summary(ctx: RunContext) -> RunSummary:
    """Summarise the run from the ops tables, so it works across notebooks and processes."""
    lake = ctx.lake

    def of_this_run(table: str):
        return lake.read(table).where(F.col("run_id") == ctx.run_id)

    incremental = of_this_run(EXTRACT_CONTROL).where("low_watermark IS NOT NULL").count() > 0
    loads = of_this_run(RUN_LOG).orderBy("logged_at").collect()
    quarantine = (
        of_this_run(QUARANTINE)
        .groupBy("table_name", "reasons")
        .count()
        .orderBy("table_name", "reasons")
        .collect()
    )
    rules = of_this_run(QUALITY_RESULT).orderBy("checkpoint", "table_name", "rule").collect()
    checks = of_this_run(RECONCILIATION).orderBy("checked_at", "check_name", "subject").collect()

    return RunSummary(
        run_id=ctx.run_id,
        mode="incremental load" if incremental else "full load",
        loads=tuple(
            LoadRecord(
                row["layer"],
                row["table_name"],
                row["rows_read"],
                row["rows_rejected"],
                row["rows_deduplicated"],
                row["rows_inserted"],
                row["rows_updated"],
                row["detail"],
            )
            for row in loads
        ),
        quarantine=tuple(
            QuarantineCount(row["table_name"], row["reasons"], row["count"]) for row in quarantine
        ),
        rules=tuple(
            RuleResult(
                row["checkpoint"],
                row["rule"],
                row["kind"],
                row["table_name"],
                Severity(row["severity"]),
                row["failed_rows"],
                row["sample"],
            )
            for row in rules
        ),
        reconciliations=tuple(
            Reconciliation(
                row["checkpoint"],
                row["check_name"],
                row["subject"],
                row["metric"],
                row["expected"],
                row["actual"],
                row["detail"],
            )
            for row in checks
        ),
    )
