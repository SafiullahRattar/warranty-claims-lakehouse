"""Source-to-target reconciliation: row counts, key checksums and amount totals.

Three comparisons, each exact:

1. extract to bronze: what the source said it sent (manifest or database control query)
   against what this run appended to Bronze.
2. source to silver: the source's current totals against Silver plus the rows held in
   quarantine. Nothing may disappear between the two.
3. silver to gold: Silver claims, payments and assessed amounts against the claim fact.
"""

from collections.abc import Callable
from decimal import Decimal

from pyspark.sql import functions as F

from warranty_lakehouse.bronze.claims_source import ClaimsSource, ControlTotals
from warranty_lakehouse.bronze.sources import DATABASE_TABLES, FILE_EXTRACTS
from warranty_lakehouse.gold.model import DIMENSIONS, FACT_CLAIM
from warranty_lakehouse.quality.results import Reconciliation
from warranty_lakehouse.run import RunContext
from warranty_lakehouse.silver.specs import SILVER_TABLES, SilverTable
from warranty_lakehouse.tables import EXTRACT_CONTROL, QUARANTINE, view_name

_CENT = Decimal("0.01")
_AMOUNT_COLUMNS = {table.table: table.amount for table in DATABASE_TABLES}
_SILVER_BY_SOURCE = {table.source: table for table in SILVER_TABLES}


def _crc32(expression: str) -> str:
    return f"crc32(cast({expression} AS binary))"


def _integer(expression: str) -> str:
    return f"try_cast({expression} AS bigint)"


def _compare(
    checkpoint: str,
    check: str,
    subject: str,
    expected: ControlTotals,
    actual: ControlTotals,
    *,
    with_amount: bool,
    detail: str = "",
) -> list[Reconciliation]:
    metrics = [
        ("row_count", expected.row_count, actual.row_count),
        ("key_checksum", expected.key_checksum, actual.key_checksum),
    ]
    if with_amount:
        metrics.append(("amount_total", expected.amount_total, actual.amount_total))
    return [
        Reconciliation(
            checkpoint,
            check,
            subject,
            metric,
            Decimal(want).quantize(_CENT),
            Decimal(got).quantize(_CENT),
            detail,
        )
        for metric, want, got in metrics
    ]


def _totals(ctx: RunContext, sql: str) -> ControlTotals:
    return ControlTotals.from_row(ctx.spark.sql(sql).first())


def _add(first: ControlTotals, second: ControlTotals) -> ControlTotals:
    return ControlTotals(
        first.row_count + second.row_count,
        first.key_checksum + second.key_checksum,
        first.amount_total + second.amount_total,
    )


def _totals_select(checksum: str, amount: str | None) -> str:
    amount_total = f"coalesce(sum({amount}), 0)" if amount else "0"
    return (
        f"count(*) AS row_count, coalesce(sum({checksum}), 0) AS key_checksum, "
        f"cast({amount_total} AS decimal(38,2)) AS amount_total, "
        "cast(NULL AS string) AS high_watermark"
    )


def extract_to_bronze(ctx: RunContext) -> list[Reconciliation]:
    """Compare each of this run's extracts with the rows it appended to Bronze."""
    loads = ctx.lake.read(EXTRACT_CONTROL).where(F.col("run_id") == ctx.run_id)
    results = []
    for load in loads.orderBy("table_name").collect():
        expected = ControlTotals(
            load["expected_rows"], load["expected_key_checksum"], load["expected_amount"]
        )
        landed = ControlTotals(
            load["landed_rows"], load["landed_key_checksum"], load["landed_amount"]
        )
        results += _compare(
            "silver",
            "extract to bronze",
            load["table_name"],
            expected,
            landed,
            with_amount=_AMOUNT_COLUMNS.get(load["table_name"]) is not None,
        )
    return results


def _silver_and_quarantine(
    ctx: RunContext, spec: SilverTable, checksum: Callable[[str], str], amount: str | None
) -> tuple[ControlTotals, ControlTotals]:
    """Totals of a Silver table, and of the quarantined records that are not in it.

    A quarantined record counts while its key is absent from Silver; once a corrected version
    loads, the key is in Silver and the quarantine entry is history.
    """
    view = view_name(spec.name)
    silver_key = f"cast({spec.key} AS string)"
    silver = _totals(ctx, f"SELECT {_totals_select(checksum(silver_key), amount)} FROM {view}")
    quarantined_amount = (
        f"try_cast(get_json_object(record, '$.{amount}') AS decimal(38,2))" if amount else None
    )
    held = _totals(
        ctx,
        f"""
        WITH latest AS (
            SELECT record_key, record,
                   row_number() OVER (
                       PARTITION BY record_key ORDER BY run_id DESC, quarantined_at DESC
                   ) AS recency
            FROM {view_name(QUARANTINE)}
            WHERE table_name = '{spec.name}'
        )
        SELECT {_totals_select(checksum("record_key"), quarantined_amount)}
        FROM latest AS q
        WHERE recency = 1
          AND NOT EXISTS (SELECT 1 FROM {view} AS s WHERE {silver_key} = q.record_key)
        """,
    )
    return silver, held


def source_to_silver(ctx: RunContext, claims_source: ClaimsSource) -> list[Reconciliation]:
    """Compare every source with its Silver table plus quarantine."""
    results = []
    for table in DATABASE_TABLES:
        spec = _SILVER_BY_SOURCE[table.table]
        expected = claims_source.totals(table)
        silver, held = _silver_and_quarantine(ctx, spec, _integer, table.amount)
        detail = f"silver {silver.row_count:,} rows + quarantine {held.row_count:,} rows"
        if table.amount:
            detail += f"; silver {silver.amount_total:,.2f} + quarantine {held.amount_total:,.2f}"
        results += _compare(
            "silver",
            "source to silver",
            spec.name,
            expected,
            _add(silver, held),
            with_amount=table.amount is not None,
            detail=detail,
        )
    for extract in FILE_EXTRACTS:
        spec = _SILVER_BY_SOURCE[extract.table]
        # Extracts are deltas, so the source side is every distinct key Bronze has received.
        expected = _totals(
            ctx,
            f"SELECT {_totals_select(_crc32('source_key'), None)} FROM ("
            f"SELECT DISTINCT {extract.key} AS source_key FROM {view_name(extract.table)} "
            f"WHERE {extract.key} IS NOT NULL)",
        )
        silver, held = _silver_and_quarantine(ctx, spec, _crc32, None)
        results += _compare(
            "silver",
            "source to silver",
            spec.name,
            expected,
            _add(silver, held),
            with_amount=False,
            detail=f"silver {silver.row_count:,} rows + quarantine {held.row_count:,} rows",
        )
    return results


def _value(ctx: RunContext, sql: str) -> Decimal:
    return Decimal(ctx.spark.sql(sql).first()[0]).quantize(_CENT)


def silver_to_gold(ctx: RunContext) -> list[Reconciliation]:
    """Compare Silver with the star schema built from it."""
    fact = view_name(FACT_CLAIM)
    pairs = [
        (
            FACT_CLAIM,
            "row_count",
            "SELECT count(*) FROM silver_claim",
            f"SELECT count(*) FROM {fact}",
        ),
        (
            FACT_CLAIM,
            "paid_amount",
            "SELECT coalesce(sum(p.amount), 0) FROM silver_payment AS p "
            "WHERE EXISTS (SELECT 1 FROM silver_claim AS c WHERE c.claim_id = p.claim_id)",
            f"SELECT coalesce(sum(paid_amount), 0) FROM {fact}",
        ),
        (
            FACT_CLAIM,
            "assessed_amount",
            "SELECT coalesce(sum(i.assessed_amount), 0) FROM silver_claim_item AS i "
            "WHERE EXISTS (SELECT 1 FROM silver_claim AS c WHERE c.claim_id = i.claim_id)",
            f"SELECT coalesce(sum(assessed_amount), 0) FROM {fact}",
        ),
    ]
    for dimension, source in zip(
        DIMENSIONS, ("silver_builder", "silver_home", "silver_employee"), strict=True
    ):
        pairs.append(
            (
                dimension.table,
                "row_count",
                # One more than Silver: the Unknown member.
                f"SELECT count(*) + 1 FROM {source}",
                f"SELECT count(*) FROM {view_name(dimension.table)}",
            )
        )
    return [
        Reconciliation(
            "gold", "silver to gold", subject, metric, _value(ctx, expected), _value(ctx, actual)
        )
        for subject, metric, expected, actual in pairs
    ]
