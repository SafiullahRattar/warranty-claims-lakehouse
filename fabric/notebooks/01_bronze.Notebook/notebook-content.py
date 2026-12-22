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

# # 01 Bronze
# Appends what each source delivered since the last run to the Bronze Delta tables, as delivered,
# with ingestion metadata. CRM and HR extracts are read from dated folders under `Files/landing`;
# the claims database is read by its `modified_at` watermark.
#
# All logic lives in the `warranty_lakehouse` package, installed through the attached Environment.

# PARAMETERS CELL ********************

# Set by the Data Factory pipeline. Left empty, this notebook starts a new run.
run_id = ""
# Relative paths resolve against the notebook's default Lakehouse. Use full abfss:// OneLake
# paths to read or write another Lakehouse.
landing_root = "Files/landing"
tables_root = "Tables"
# "files" reads the claims tables from CSV snapshots under <landing_root>/claimsdb.
# "jdbc" reads SQL Server, with the connection details taken from Azure Key Vault.
claims_source = "files"
key_vault_url = ""
# Minutes re-read behind the database watermark to catch late commits.
lookback_minutes = 30

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from warranty_lakehouse.bronze.claims_source import FileClaimsSource, JdbcClaimsSource
from warranty_lakehouse.bronze.ingest import ingest_all
from warranty_lakehouse.config import Settings
from warranty_lakehouse.run import open_run

if claims_source == "jdbc":
    def secret(name: str) -> str:
        return notebookutils.credentials.getSecret(key_vault_url, name)

    source = JdbcClaimsSource(
        spark, secret("claims-db-jdbc-url"), secret("claims-db-user"), secret("claims-db-password")
    )
else:
    source = FileClaimsSource(spark, f"{landing_root}/claimsdb")

settings = Settings(landing_root, tables_root, lookback_minutes)
with open_run(spark, settings, run_id or None) as run:
    ingest_all(run, source)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.read.format("delta").load(f"{tables_root}/ops/run_log").where(f"run_id = '{run.run_id}'"))
notebookutils.notebook.exit(run.run_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
