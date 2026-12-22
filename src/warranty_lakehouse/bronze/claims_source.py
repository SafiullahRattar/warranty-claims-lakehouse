"""Readers for the claims database: SQL Server over JDBC, or CSV snapshots of its tables."""

from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from warranty_lakehouse.bronze import tsql
from warranty_lakehouse.bronze.sources import DatabaseTable


@dataclass(frozen=True)
class ControlTotals:
    """Row count, key checksum and amount total of a set of rows."""

    row_count: int
    key_checksum: int
    amount_total: Decimal
    high_watermark: str | None = None

    @staticmethod
    def from_row(row: Row) -> "ControlTotals":
        return ControlTotals(
            row_count=int(row["row_count"]),
            key_checksum=int(row["key_checksum"]),
            amount_total=Decimal(row["amount_total"]),
            high_watermark=row["high_watermark"],
        )


class ClaimsSource(Protocol):
    """The claims database as Bronze needs it.

    Watermarks are `YYYY-MM-DD HH:MM:SS` strings of the modified_at column. `low` is exclusive,
    `high` inclusive, and a missing `low` means the whole table.
    """

    description: str

    def totals(self, table: DatabaseTable, low: str | None = None) -> ControlTotals: ...

    def changes(self, table: DatabaseTable, low: str | None, high: str) -> DataFrame: ...


class JdbcClaimsSource:
    """SQL Server through Spark JDBC. Filters and control totals run in the database."""

    description = "SQL Server over JDBC"
    _DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"

    def __init__(self, spark: SparkSession, url: str, user: str, password: str) -> None:
        self._spark = spark
        self._options = {
            "url": url,
            "driver": self._DRIVER,
            "user": user,
            "password": password,
            # datetime2 carries no time zone: read it as wall-clock time.
            "preferTimestampNTZ": "true",
        }

    def _query(self, sql: str) -> DataFrame:
        return self._spark.read.format("jdbc").options(**self._options, query=sql).load()

    def totals(self, table: DatabaseTable, low: str | None = None) -> ControlTotals:
        return ControlTotals.from_row(self._query(tsql.totals_query(table, low)).first())

    def changes(self, table: DatabaseTable, low: str | None, high: str) -> DataFrame:
        return self._query(tsql.changes_query(table, low, high))


class FileClaimsSource:
    """CSV snapshots of the claims tables, for tests and runs without a database."""

    description = "CSV snapshots of the claims tables"

    def __init__(self, spark: SparkSession, folder: str) -> None:
        self._spark = spark
        self._folder = folder.rstrip("/")

    def _read(self, table: DatabaseTable, low: str | None, high: str | None) -> DataFrame:
        path = f"{self._folder}/{table.source_table}.csv"
        rows = self._spark.read.option("header", True).option("escape", '"').csv(path)
        if low is not None:
            rows = rows.where(F.col("modified_at") > low)
        if high is not None:
            rows = rows.where(F.col("modified_at") <= high)
        return rows

    def totals(self, table: DatabaseTable, low: str | None = None) -> ControlTotals:
        amount = F.col(table.amount) if table.amount else F.lit(None)
        row = (
            self._read(table, low, None)
            .agg(
                F.count("*").alias("row_count"),
                F.coalesce(F.sum(F.col(table.key).try_cast("long")), F.lit(0)).alias(
                    "key_checksum"
                ),
                F.coalesce(F.sum(amount.try_cast("decimal(38,2)")), F.lit(0))
                .cast("decimal(38,2)")
                .alias("amount_total"),
                F.max("modified_at").alias("high_watermark"),
            )
            .first()
        )
        return ControlTotals.from_row(row)

    def changes(self, table: DatabaseTable, low: str | None, high: str) -> DataFrame:
        return self._read(table, low, high)
