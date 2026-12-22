"""One run of the pipeline: its id, its watermarks and its log."""

from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from warranty_lakehouse.config import Settings
from warranty_lakehouse.lakehouse import Lakehouse
from warranty_lakehouse.tables import OPS_SCHEMAS, RUN_LOG, WATERMARK


def new_run_id() -> str:
    """A run id that sorts by start time, so `_run_id > watermark` means "newer run"."""
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


def latest_run_id(spark: SparkSession, settings: Settings) -> str:
    """The most recent run in the run log: what a notebook run by hand should continue."""
    run_log = Lakehouse(spark, settings.tables_root).read(RUN_LOG)
    run_id = run_log.agg(F.max("run_id")).first()[0]
    if run_id is None:
        raise LookupError("No run has been logged yet: run the Bronze layer first")
    return run_id


class Watermarks:
    """How far each incremental load has read, stored in a Delta table.

    A Bronze watermark is the last extract date or modified_at taken from the source. A Silver
    watermark is the id of the last run whose Bronze rows were merged.
    """

    def __init__(self, lake: Lakehouse) -> None:
        self._lake = lake
        self._values = {row["name"]: row["value"] for row in lake.read(WATERMARK).collect()}
        self._pending: dict[str, str] = {}

    def get(self, name: str) -> str | None:
        return self._values.get(name)

    def set(self, name: str, value: str) -> None:
        self._values[name] = value
        self._pending[name] = value

    def commit(self, run_id: str) -> None:
        if not self._pending:
            return
        now = datetime.now(UTC)
        rows = [(name, value, run_id, now) for name, value in self._pending.items()]
        updates = self._lake.spark.createDataFrame(rows, OPS_SCHEMAS[WATERMARK])
        self._lake.merge(WATERMARK, updates, "name")
        self._pending.clear()


@dataclass
class RunContext:
    spark: SparkSession
    lake: Lakehouse
    settings: Settings
    run_id: str
    watermarks: Watermarks
    _buffer: dict[str, list[tuple]] = field(default_factory=lambda: defaultdict(list))

    def record(self, table: str, row: tuple) -> None:
        """Queue a row for one of the ops tables; `flush` writes it."""
        self._buffer[table].append(row)

    def log(
        self,
        layer: str,
        table: str,
        *,
        rows_read: int = 0,
        rows_rejected: int = 0,
        rows_deduplicated: int = 0,
        rows_inserted: int = 0,
        rows_updated: int = 0,
        detail: str = "",
    ) -> None:
        """Queue a run log entry with the row counts of one table load."""
        counts = (rows_read, rows_rejected, rows_deduplicated, rows_inserted, rows_updated)
        self.record(RUN_LOG, (self.run_id, layer, table, *counts, detail, datetime.now(UTC)))

    def flush(self) -> None:
        """Write queued ops rows and watermarks. Called at the end of every layer."""
        for table, rows in self._buffer.items():
            self.lake.append(table, self.spark.createDataFrame(rows, OPS_SCHEMAS[table]))
        self._buffer.clear()
        self.watermarks.commit(self.run_id)


@contextmanager
def open_run(
    spark: SparkSession, settings: Settings, run_id: str | None = None
) -> Iterator[RunContext]:
    """Start (or, with a run_id, rejoin) a run and persist its log however it ends.

    Each Fabric notebook opens the same run_id handed down by the pipeline, so the four
    layers share one run in the logs.
    """
    lake = Lakehouse(spark, settings.tables_root)
    lake.ensure(OPS_SCHEMAS)
    context = RunContext(spark, lake, settings, run_id or new_run_id(), Watermarks(lake))
    try:
        yield context
    finally:
        context.flush()
