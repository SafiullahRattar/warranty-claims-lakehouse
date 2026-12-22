"""Bronze ingestion: append what each source delivered since the last run, as delivered.

Every source column is stored as a string next to ingestion metadata. For each load the
control totals of the extract (its manifest, or a query run by the database) are stored beside
the totals of the rows that landed, for the reconciliation step to compare.
"""

import json
from datetime import datetime, timedelta
from decimal import Decimal

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from warranty_lakehouse.bronze.claims_source import ClaimsSource, ControlTotals
from warranty_lakehouse.bronze.sources import (
    DATABASE_TABLES,
    FILE_EXTRACTS,
    DatabaseTable,
    FileExtract,
)
from warranty_lakehouse.bronze.tsql import SOURCE_SCHEMA
from warranty_lakehouse.run import RunContext
from warranty_lakehouse.tables import BRONZE, EXTRACT_CONTROL

MANIFEST_NAME = "manifest.json"
WATERMARK_FORMAT = "%Y-%m-%d %H:%M:%S"
_EXTRACT_DATE = r"/(\d{4}-\d{2}-\d{2})/[^/]+$"


def crc32_checksum(key: Column) -> Column:
    """Checksum of a text key, matching the CRC32 control total in an extract manifest."""
    return F.crc32(key.cast("binary"))


def integer_checksum(key: Column) -> Column:
    """Checksum of an integer key: the hash total SQL Server computes as SUM(key)."""
    return key.try_cast("long")


def _stamp(ctx: RunContext, rows: DataFrame, system: str) -> DataFrame:
    """Cast source columns to string and add the ingestion metadata columns."""
    source_columns = [name for name in rows.columns if not name.startswith("_")]
    return rows.select(
        *[F.col(name).cast("string").alias(name) for name in source_columns],
        F.lit(ctx.run_id).alias("_run_id"),
        F.current_timestamp().alias("_ingested_at"),
        F.lit(system).alias("_source_system"),
        F.col("_source_object"),
        F.col("_source_watermark"),
    )


def _read_extract(ctx: RunContext, extract: FileExtract) -> DataFrame:
    """All files of one extract, each row tagged with its file and extract date."""
    path = f"{ctx.settings.landing_root}/{extract.glob}"
    source_file = F.col("_metadata.file_path").alias("_source_object")
    if extract.file_name.endswith(".json"):
        # Workday reports wrap their rows in a Report_Entry array.
        reader = ctx.spark.read.option("multiLine", True).option("primitivesAsString", True)
        report = reader.json(path).select(F.explode("Report_Entry").alias("entry"), source_file)
        rows = report.select("entry.*", "_source_object")
    else:
        reader = ctx.spark.read.option("header", True).option("escape", '"')
        rows = reader.csv(path).select("*", source_file)
    extract_date = F.regexp_extract("_source_object", _EXTRACT_DATE, 1)
    return rows.withColumn("_source_watermark", extract_date)


def _manifest_totals(ctx: RunContext, extract: FileExtract, dates: list[str]) -> ControlTotals:
    """Control totals the source system shipped with the extracts of the given dates."""
    row_count = key_checksum = 0
    for extract_date in dates:
        path = f"{ctx.settings.landing_root}/{extract.system}/{extract_date}/{MANIFEST_NAME}"
        manifest = json.loads(ctx.spark.read.text(path, wholetext=True).first()[0])
        entry = manifest["files"][extract.file_name]
        row_count += entry["row_count"]
        key_checksum += entry["key_checksum"]
    return ControlTotals(row_count, key_checksum, Decimal(0))


def _landed_totals(
    ctx: RunContext, table: str, checksum: Column, amount: str | None
) -> ControlTotals:
    """Totals of the rows this run appended, read back from the Delta table."""
    landed = ctx.lake.read(table).where(F.col("_run_id") == ctx.run_id)
    amount_value = F.col(amount) if amount else F.lit(None)
    row = landed.agg(
        F.count("*").alias("row_count"),
        F.coalesce(F.sum(checksum), F.lit(0)).alias("key_checksum"),
        F.coalesce(F.sum(amount_value.try_cast("decimal(38,2)")), F.lit(0))
        .cast("decimal(38,2)")
        .alias("amount_total"),
        F.lit(None).cast("string").alias("high_watermark"),
    ).first()
    return ControlTotals.from_row(row)


def _record_load(
    ctx: RunContext,
    table: str,
    low: str | None,
    high: str,
    expected: ControlTotals,
    landed: ControlTotals,
) -> None:
    ctx.record(
        EXTRACT_CONTROL,
        (
            ctx.run_id,
            table,
            low,
            high,
            expected.row_count,
            expected.key_checksum,
            expected.amount_total,
            landed.row_count,
            landed.key_checksum,
            landed.amount_total,
        ),
    )
    ctx.log(
        BRONZE,
        table,
        rows_read=expected.row_count,
        rows_inserted=landed.row_count,
        detail=f"after {low or 'the beginning'}, up to {high}",
    )
    ctx.watermarks.set(table, high)


def ingest_extract(ctx: RunContext, extract: FileExtract) -> None:
    """Append the files of every extract date newer than the stored watermark."""
    last = ctx.watermarks.get(extract.table)
    rows = _read_extract(ctx, extract)
    if last is not None:
        rows = rows.where(F.col("_source_watermark") > last)
    dates = sorted(row[0] for row in rows.select("_source_watermark").distinct().collect())
    if not dates:
        return
    ctx.lake.append(extract.table, _stamp(ctx, rows, extract.system))
    expected = _manifest_totals(ctx, extract, dates)
    landed = _landed_totals(ctx, extract.table, crc32_checksum(F.col(extract.key)), None)
    _record_load(ctx, extract.table, last, dates[-1], expected, landed)


def _lookback(watermark: str | None, minutes: int) -> str | None:
    if watermark is None:
        return None
    earlier = datetime.strptime(watermark, WATERMARK_FORMAT) - timedelta(minutes=minutes)
    return earlier.strftime(WATERMARK_FORMAT)


def ingest_database_table(ctx: RunContext, source: ClaimsSource, table: DatabaseTable) -> None:
    """Append the rows modified since the stored watermark, less a lookback window.

    The window re-reads a little of what the last run saw, so a transaction that committed late
    with an older modified_at is not missed. Silver ignores the rows it already has.
    """
    low = _lookback(ctx.watermarks.get(table.table), ctx.settings.lookback_minutes)
    expected = source.totals(table, low)
    if expected.row_count == 0 or expected.high_watermark is None:
        return
    high = expected.high_watermark
    rows = source.changes(table, low, high).select(
        "*",
        F.lit(f"{SOURCE_SCHEMA}.{table.source_table}").alias("_source_object"),
        F.lit(high).alias("_source_watermark"),
    )
    ctx.lake.append(table.table, _stamp(ctx, rows, "claims"))
    landed = _landed_totals(ctx, table.table, integer_checksum(F.col(table.key)), table.amount)
    _record_load(ctx, table.table, low, high, expected, landed)


def ingest_all(ctx: RunContext, claims_source: ClaimsSource) -> None:
    """Run the Bronze layer for every source."""
    try:
        for extract in FILE_EXTRACTS:
            ingest_extract(ctx, extract)
        for table in DATABASE_TABLES:
            ingest_database_table(ctx, claims_source, table)
    finally:
        ctx.flush()
