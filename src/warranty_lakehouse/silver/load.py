"""Silver load: conform new Bronze rows, quarantine the invalid ones, MERGE the rest."""

from pyspark.sql import functions as F

from warranty_lakehouse.run import RunContext
from warranty_lakehouse.silver.conform import RAW_RECORD, REJECT_REASONS, conform, latest_versions
from warranty_lakehouse.silver.specs import SILVER_TABLES, SilverTable
from warranty_lakehouse.tables import QUARANTINE, SILVER


def load_table(ctx: RunContext, spec: SilverTable) -> None:
    """Upsert the Bronze rows that arrived since this table's last Silver load.

    The MERGE only overwrites a row with a strictly newer version, so re-read rows, exact
    duplicates and late-arriving older versions leave Silver untouched and the load can be
    repeated safely.
    """
    bronze = ctx.lake.read(spec.source)
    last_run = ctx.watermarks.get(spec.name)
    if last_run is not None:
        bronze = bronze.where(F.col("_run_id") > last_run)
    staged = conform(bronze, spec).cache()
    try:
        rows_read = staged.count()
        if rows_read == 0:
            return
        rejected = staged.where(F.col(REJECT_REASONS) != "")
        rows_rejected = rejected.count()
        if rows_rejected:
            ctx.lake.append(
                QUARANTINE,
                rejected.select(
                    F.lit(spec.name).alias("table_name"),
                    F.col(spec.key).cast("string").alias("record_key"),
                    F.col(REJECT_REASONS).alias("reasons"),
                    F.col(RAW_RECORD).alias("record"),
                    F.lit(ctx.run_id).alias("run_id"),
                    F.current_timestamp().alias("quarantined_at"),
                ),
            )
        valid = staged.where(F.col(REJECT_REASONS) == "").select(*spec.column_names, "_run_id")
        latest = latest_versions(valid, spec).cache()
        rows_latest = latest.count()
        newer = f"s.{spec.order_by} > t.{spec.order_by}"
        counts = ctx.lake.merge(spec.name, latest, spec.key, update_when=newer)
        latest.unpersist()
        ctx.watermarks.set(spec.name, ctx.run_id)
        ctx.log(
            SILVER,
            spec.name,
            rows_read=rows_read,
            rows_rejected=rows_rejected,
            rows_deduplicated=rows_read - rows_rejected - rows_latest,
            rows_inserted=counts.inserted,
            rows_updated=counts.updated,
        )
    finally:
        staged.unpersist()


def load_all(ctx: RunContext) -> None:
    """Run the Silver layer for every table."""
    try:
        for spec in SILVER_TABLES:
            load_table(ctx, spec)
    finally:
        ctx.flush()
