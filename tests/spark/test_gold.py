import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

from warranty_lakehouse.config import Settings
from warranty_lakehouse.gold.build import upsert_dimension
from warranty_lakehouse.gold.model import Dimension
from warranty_lakehouse.lakehouse import Lakehouse
from warranty_lakehouse.run import open_run


def test_dimension_keys_stay_stable_and_only_changed_rows_are_rewritten(spark, tmp_path):
    settings = Settings(str(tmp_path / "landing"), str(tmp_path / "Tables"))
    dimension = Dimension(
        table="gold.dim_thing",
        surrogate_key="thing_key",
        natural_key="thing_id",
        query="",
        unknown={"thing_id": "UNKNOWN", "name": "Unknown thing"},
    )
    schema = "thing_id string, name string"

    with open_run(spark, settings, "run-1") as ctx:
        upsert_dimension(
            ctx, dimension, spark.createDataFrame([("b", "Beta"), ("a", "Alpha")], schema)
        )
    with open_run(spark, settings, "run-2") as ctx:
        changed = [("a", "Alpha"), ("b", "Beta renamed"), ("0", "Zero")]
        upsert_dimension(ctx, dimension, spark.createDataFrame(changed, schema))

    rows = {
        row["thing_id"]: (row["thing_key"], row["name"], row["_run_id"])
        for row in Lakehouse(spark, settings.tables_root).read("gold.dim_thing").collect()
    }
    assert rows == {
        "UNKNOWN": (-1, "Unknown thing", "run-1"),
        "a": (1, "Alpha", "run-1"),
        "b": (2, "Beta renamed", "run-2"),
        "0": (3, "Zero", "run-2"),
    }
