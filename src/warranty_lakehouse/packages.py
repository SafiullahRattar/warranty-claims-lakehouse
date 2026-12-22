"""Maven coordinates of the jars a Spark session outside Fabric downloads.

Keep them in step with the pyspark and delta-spark pins in pyproject.toml: the Delta artifact
name carries the Spark minor version and the Scala version.
"""

DELTA_PACKAGE = "io.delta:delta-spark_4.1_2.13:4.2.0"
MSSQL_JDBC_PACKAGE = "com.microsoft.sqlserver:mssql-jdbc:13.6.3.jre11"
