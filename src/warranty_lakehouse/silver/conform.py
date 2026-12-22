"""Turn raw Bronze rows into typed, standardised rows and decide which ones are valid."""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from warranty_lakehouse.silver.specs import SilverTable

REJECT_REASONS = "_reject_reasons"
RAW_RECORD = "_record"


def conform(bronze: DataFrame, spec: SilverTable) -> DataFrame:
    """Type every column of the spec and list why a row is unfit for Silver.

    The result has the spec's columns, the raw record as JSON, the Bronze `_run_id` and
    `_reject_reasons`: empty for a valid row, otherwise a comma separated list. A value that
    does not parse is never silently turned into a null: it is a reject reason.
    """
    typed: list[Column] = []
    reasons: list[Column] = []
    for column in spec.columns:
        raw = F.nullif(F.trim(F.col(column.source)), F.lit(""))
        value = raw.try_cast(column.dtype)
        if column.normalise:
            value = getattr(F, column.normalise)(value)
        typed.append(value.alias(column.name))
        if column.dtype != "string":
            unparseable = raw.isNotNull() & value.isNull()
            reasons.append(F.when(unparseable, F.lit(f"unparseable_{column.name}")))
        if column.required:
            reasons.append(F.when(raw.isNull(), F.lit(f"missing_{column.name}")))

    raw_record = F.to_json(F.struct(*[F.col(column.source) for column in spec.columns]))
    staged = bronze.select(
        *typed,
        raw_record.alias(RAW_RECORD),
        F.col("_run_id"),
        F.concat_ws(",", *reasons).alias("_parse_reasons"),
    )
    # Row checks read the typed columns. A check whose condition is null (a missing optional
    # value) passes: only a condition that is false rejects the row.
    failed_checks = [F.when(~F.expr(c.condition), F.lit(c.reason)) for c in spec.checks]
    all_reasons = F.concat_ws(",", F.nullif("_parse_reasons", F.lit("")), *failed_checks)
    return staged.withColumn(REJECT_REASONS, all_reasons).drop("_parse_reasons")


def latest_versions(rows: DataFrame, spec: SilverTable) -> DataFrame:
    """Keep one row per key: the newest version, so duplicates and stale copies collapse."""
    newest_first = Window.partitionBy(spec.key).orderBy(
        F.col(spec.order_by).desc(), F.col("_run_id").desc()
    )
    ranked = rows.withColumn("_recency", F.row_number().over(newest_first))
    return ranked.where(F.col("_recency") == 1).drop("_recency")
