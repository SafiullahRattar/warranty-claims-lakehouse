"""Delta Lake reads and writes by table name."""

from collections.abc import Iterable
from dataclasses import dataclass

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from warranty_lakehouse.tables import view_name


@dataclass(frozen=True)
class MergeCounts:
    inserted: int
    updated: int


class Lakehouse:
    """The Delta tables under one root folder (`Tables` in a Fabric Lakehouse)."""

    def __init__(self, spark: SparkSession, tables_root: str) -> None:
        self.spark = spark
        self._root = tables_root.rstrip("/")

    def path(self, table: str) -> str:
        schema, name = table.split(".")
        return f"{self._root}/{schema}/{name}"

    def exists(self, table: str) -> bool:
        return DeltaTable.isDeltaTable(self.spark, self.path(table))

    def read(self, table: str) -> DataFrame:
        return self.spark.read.format("delta").load(self.path(table))

    def append(self, table: str, rows: DataFrame) -> None:
        """Add rows, accepting new source columns so Bronze survives additive drift."""
        writer = rows.write.format("delta").mode("append").option("mergeSchema", "true")
        writer.save(self.path(table))

    def overwrite(self, table: str, rows: DataFrame) -> None:
        writer = rows.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        writer.save(self.path(table))

    def ensure(self, schemas: dict[str, str]) -> None:
        """Create each table empty, with the given DDL schema, unless it already exists."""
        for table, schema in schemas.items():
            if not self.exists(table):
                self.append(table, self.spark.createDataFrame([], schema))

    def merge(
        self, table: str, updates: DataFrame, key: str, update_when: str | None = None
    ) -> MergeCounts:
        """Upsert `updates` (alias s) into the table (alias t) on one key column.

        Matched rows are updated only when `update_when` holds, which is how a stale or
        unchanged version of a row is ignored.
        """
        if not self.exists(table):
            updates.write.format("delta").save(self.path(table))
            return MergeCounts(inserted=self.read(table).count(), updated=0)
        target = DeltaTable.forPath(self.spark, self.path(table))
        (
            target.alias("t")
            .merge(updates.alias("s"), f"t.{key} = s.{key}")
            .whenMatchedUpdateAll(condition=update_when)
            .whenNotMatchedInsertAll()
            .execute()
        )
        merges = target.history(5).where("operation = 'MERGE'").orderBy(F.col("version").desc())
        metrics = merges.first()["operationMetrics"]
        return MergeCounts(
            inserted=int(metrics["numTargetRowsInserted"]),
            updated=int(metrics["numTargetRowsUpdated"]),
        )

    def register_views(self, tables: Iterable[str]) -> None:
        """Expose existing tables to Spark SQL as temporary views (`silver.claim` as
        `silver_claim`)."""
        for table in tables:
            if self.exists(table):
                self.read(table).createOrReplaceTempView(view_name(table))
