import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

from warranty_lakehouse.config import Settings
from warranty_lakehouse.lakehouse import Lakehouse, MergeCounts
from warranty_lakehouse.run import latest_run_id, open_run
from warranty_lakehouse.tables import OPS_SCHEMAS, RUN_LOG, WATERMARK

_VERSIONED = "id int, value string, version int"
_NEWER = "s.version > t.version"


def test_merge_inserts_new_keys_updates_newer_versions_and_ignores_stale_ones(spark, tmp_path):
    lake = Lakehouse(spark, str(tmp_path))
    first = spark.createDataFrame([(1, "a", 10), (2, "b", 10)], _VERSIONED)
    second = spark.createDataFrame([(1, "stale", 5), (2, "newer", 20), (3, "new", 1)], _VERSIONED)

    assert lake.merge("silver.thing", first, "id", _NEWER) == MergeCounts(inserted=2, updated=0)
    assert lake.merge("silver.thing", second, "id", _NEWER) == MergeCounts(inserted=1, updated=1)
    assert lake.merge("silver.thing", second, "id", _NEWER) == MergeCounts(inserted=0, updated=0)

    values = {row["id"]: row["value"] for row in lake.read("silver.thing").collect()}
    assert values == {1: "a", 2: "newer", 3: "new"}


def test_append_accepts_a_new_source_column(spark, tmp_path):
    lake = Lakehouse(spark, str(tmp_path))
    lake.append("bronze.thing", spark.createDataFrame([("1",)], "id string"))
    lake.append("bronze.thing", spark.createDataFrame([("2", "x")], "id string, added string"))

    rows = {row["id"]: row["added"] for row in lake.read("bronze.thing").collect()}
    assert rows == {"1": None, "2": "x"}


def test_run_persists_its_log_and_watermarks(spark, tmp_path):
    settings = Settings(str(tmp_path / "landing"), str(tmp_path / "Tables"))
    with open_run(spark, settings, "20261103T020000Z") as ctx:
        assert all(ctx.lake.exists(table) for table in OPS_SCHEMAS)
        assert ctx.watermarks.get("bronze.thing") is None
        ctx.watermarks.set("bronze.thing", "2026-11-02")
        ctx.log("bronze", "bronze.thing", rows_read=3, rows_inserted=3)

    assert latest_run_id(spark, settings) == "20261103T020000Z"
    with open_run(spark, settings, "20261104T020000Z") as ctx:
        assert ctx.watermarks.get("bronze.thing") == "2026-11-02"
        ctx.watermarks.set("bronze.thing", "2026-11-03")

    lake = Lakehouse(spark, settings.tables_root)
    (watermark,) = lake.read(WATERMARK).collect()
    assert (watermark["value"], watermark["run_id"]) == ("2026-11-03", "20261104T020000Z")
    (entry,) = lake.read(RUN_LOG).collect()
    assert (entry["run_id"], entry["table_name"], entry["rows_inserted"]) == (
        "20261103T020000Z",
        "bronze.thing",
        3,
    )
