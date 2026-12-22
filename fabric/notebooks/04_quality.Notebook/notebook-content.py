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

# # 04 Quality
# The quality gate. Run it twice per load: with `checkpoint = "silver"` after `02_silver`, and
# with `checkpoint = "gold"` after `03_gold`.
#
# It evaluates the rules for the checkpoint and reconciles row counts, key checksums and amount
# totals, logs every result to `ops.quality_result` and `ops.reconciliation`, and writes a
# Markdown report. A failed critical rule or an out of balance reconciliation raises an error, so
# the notebook activity fails and the pipeline stops.

# PARAMETERS CELL ********************

# Set by the Data Factory pipeline. Left empty, the latest run started by 01_bronze is continued.
run_id = ""
# Relative paths resolve against the notebook's default Lakehouse. Use full abfss:// OneLake
# paths to read or write another Lakehouse.
landing_root = "Files/landing"
tables_root = "Tables"
checkpoint = "silver"
# "files" reads the claims tables from CSV snapshots under <landing_root>/claimsdb.
# "jdbc" reads SQL Server, with the connection details taken from Azure Key Vault.
claims_source = "files"
key_vault_url = ""
# File API path of the default Lakehouse, for the Markdown report.
report_dir = "/lakehouse/default/Files/reports"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pathlib import Path

from warranty_lakehouse.bronze.claims_source import FileClaimsSource, JdbcClaimsSource
from warranty_lakehouse.config import Settings
from warranty_lakehouse.quality.gate import run_checkpoint
from warranty_lakehouse.quality.report import write_report
from warranty_lakehouse.quality.summary import load_summary
from warranty_lakehouse.run import latest_run_id, open_run

if claims_source == "jdbc":
    def secret(name: str) -> str:
        return notebookutils.credentials.getSecret(key_vault_url, name)

    source = JdbcClaimsSource(
        spark, secret("claims-db-jdbc-url"), secret("claims-db-user"), secret("claims-db-password")
    )
else:
    source = FileClaimsSource(spark, f"{landing_root}/claimsdb")

settings = Settings(landing_root, tables_root)
with open_run(spark, settings, run_id or latest_run_id(spark, settings)) as run:
    try:
        run_checkpoint(run, checkpoint, source)
    finally:
        report = write_report(load_summary(run), Path(report_dir))
        print(f"Report: {report}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
