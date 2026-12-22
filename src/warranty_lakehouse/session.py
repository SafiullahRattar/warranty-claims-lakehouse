"""Spark session for runs outside Microsoft Fabric (CI and local machines with Java).

Fabric notebooks already have a `spark` session with Delta Lake and the SQL Server JDBC driver,
so nothing here is used there.
"""

from pyspark.sql import SparkSession

from warranty_lakehouse.packages import DELTA_PACKAGE, MSSQL_JDBC_PACKAGE


def local_session(app_name: str = "warranty-claims-lakehouse") -> SparkSession:
    """A single-node session with Delta Lake enabled, sized for small data."""
    return (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.jars.packages", f"{DELTA_PACKAGE},{MSSQL_JDBC_PACKAGE}")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
