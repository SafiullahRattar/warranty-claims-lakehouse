"""Build the Gold star schema from Silver."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from warranty_lakehouse.gold.model import (
    DIM_DATE,
    DIM_DATE_QUERY,
    DIMENSIONS,
    FACT_CLAIM,
    FACT_CLAIM_KEY,
    FACT_CLAIM_QUERY,
    UNKNOWN_KEY,
    Dimension,
)
from warranty_lakehouse.run import RunContext
from warranty_lakehouse.silver.specs import SILVER_TABLES
from warranty_lakehouse.tables import GOLD

ROW_HASH = "_row_hash"
_CHANGED = f"t.{ROW_HASH} <> s.{ROW_HASH}"


def _versioned(ctx: RunContext, rows: DataFrame, hashed_columns: list[str]) -> DataFrame:
    """Add a hash of the business columns and the run that produced this version.

    The MERGE compares hashes, so a run only rewrites the rows whose content changed.
    """
    row_hash = F.sha2(F.to_json(F.struct(*hashed_columns)), 256)
    return rows.withColumn(ROW_HASH, row_hash).withColumn("_run_id", F.lit(ctx.run_id))


def upsert_dimension(ctx: RunContext, dimension: Dimension, source: DataFrame) -> None:
    """Type 1 upsert that keeps surrogate keys stable across runs.

    A natural key seen before keeps its surrogate key; new ones are numbered on from the
    highest key in the table. The Unknown member is created with the table.
    """
    lake = ctx.lake
    surrogate_key, natural_key = dimension.surrogate_key, dimension.natural_key
    attributes = source.columns
    if not lake.exists(dimension.table):
        unknown_member = ctx.spark.range(1).select(
            F.lit(UNKNOWN_KEY).alias(surrogate_key),
            *[
                F.lit(dimension.unknown.get(column.name)).cast(column.dataType).alias(column.name)
                for column in source.schema.fields
            ],
        )
        lake.overwrite(dimension.table, _versioned(ctx, unknown_member, attributes))

    assigned = lake.read(dimension.table).select(natural_key, surrogate_key)
    highest_key = max(assigned.agg(F.max(surrogate_key)).first()[0], 0)
    is_new = F.col(surrogate_key).isNull()
    position = F.row_number().over(Window.partitionBy(is_new).orderBy(natural_key))
    keyed = source.join(assigned, natural_key, "left").withColumn(
        surrogate_key, F.coalesce(F.col(surrogate_key), F.lit(highest_key) + position)
    )
    counts = lake.merge(dimension.table, _versioned(ctx, keyed, attributes), natural_key, _CHANGED)
    ctx.log(
        GOLD,
        dimension.table,
        rows_read=source.count(),
        rows_inserted=counts.inserted,
        rows_updated=counts.updated,
    )


def build_date_dimension(ctx: RunContext) -> None:
    """Rebuild the calendar. Its key is the date as yyyymmdd, so a rebuild changes no keys."""
    calendar = ctx.spark.sql(DIM_DATE_QUERY)
    ctx.lake.overwrite(DIM_DATE, calendar)
    ctx.log(GOLD, DIM_DATE, rows_read=ctx.lake.read(DIM_DATE).count())


def build_fact_claim(ctx: RunContext) -> None:
    """Recompute the claim fact from Silver and MERGE the rows that changed.

    Recomputing every claim re-resolves dimension keys, so a claim that pointed at the Unknown
    member picks up its builder or employee once that record arrives.
    """
    facts = ctx.spark.sql(FACT_CLAIM_QUERY)
    counts = ctx.lake.merge(
        FACT_CLAIM, _versioned(ctx, facts, facts.columns), FACT_CLAIM_KEY, _CHANGED
    )
    ctx.log(
        GOLD,
        FACT_CLAIM,
        rows_read=facts.count(),
        rows_inserted=counts.inserted,
        rows_updated=counts.updated,
    )


def build_all(ctx: RunContext) -> None:
    """Run the Gold layer: dimensions first, then the fact that looks their keys up."""
    try:
        ctx.lake.register_views(table.name for table in SILVER_TABLES)
        for dimension in DIMENSIONS:
            upsert_dimension(ctx, dimension, ctx.spark.sql(dimension.query))
        build_date_dimension(ctx)
        ctx.lake.register_views(dimension.table for dimension in DIMENSIONS)
        build_fact_claim(ctx)
    finally:
        ctx.flush()
