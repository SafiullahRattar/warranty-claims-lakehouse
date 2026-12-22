# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "076c375d-d8b6-4e36-8ead-751d90597bc4",
# META       "default_lakehouse_name": "warranty_claims",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
# META       "known_lakehouses": [
# META         {
# META           "id": "076c375d-d8b6-4e36-8ead-751d90597bc4"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "761c6bf7-be9a-459b-beff-0c1f44d570aa",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 03 Gold
# Upserts the builder, home and employee dimensions with stable surrogate keys, rebuilds the date
# dimension and MERGEs the claim fact. Run it only after `04_quality` has passed the `silver`
# checkpoint.

# PARAMETERS CELL ********************

# Set by the Data Factory pipeline. Left empty, the latest run started by 01_bronze is continued.
run_id = ""
# Relative paths resolve against the notebook's default Lakehouse. Use full abfss:// OneLake
# paths to read or write another Lakehouse.
landing_root = "Files/landing"
tables_root = "Tables"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from warranty_lakehouse.config import Settings
from warranty_lakehouse.gold.build import build_all
from warranty_lakehouse.run import latest_run_id, open_run

settings = Settings(landing_root, tables_root)
with open_run(spark, settings, run_id or latest_run_id(spark, settings)) as run:
    build_all(run)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.read.format("delta").load(f"{tables_root}/ops/run_log").where(f"run_id = '{run.run_id}'"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
