"""Names and layout of the lakehouse tables.

Tables are named `schema.table`. The schema is the medallion layer (bronze, silver, gold) or
`ops` for run logs and control tables, and maps to a folder: `Tables/silver/claim`.
"""

BRONZE = "bronze"
SILVER = "silver"
GOLD = "gold"
OPS = "ops"

WATERMARK = "ops.watermark"
RUN_LOG = "ops.run_log"
EXTRACT_CONTROL = "ops.extract_control"
QUARANTINE = "ops.quarantine"
QUALITY_RESULT = "ops.quality_result"
RECONCILIATION = "ops.reconciliation"

# Created empty on the first run so every later step can read them.
OPS_SCHEMAS: dict[str, str] = {
    WATERMARK: "name string, value string, run_id string, updated_at timestamp",
    RUN_LOG: (
        "run_id string, layer string, table_name string, rows_read long, rows_rejected long, "
        "rows_deduplicated long, rows_inserted long, rows_updated long, detail string, "
        "logged_at timestamp"
    ),
    EXTRACT_CONTROL: (
        "run_id string, table_name string, low_watermark string, high_watermark string, "
        "expected_rows long, expected_key_checksum long, expected_amount decimal(38,2), "
        "landed_rows long, landed_key_checksum long, landed_amount decimal(38,2)"
    ),
    QUARANTINE: (
        "table_name string, record_key string, reasons string, record string, run_id string, "
        "quarantined_at timestamp"
    ),
    QUALITY_RESULT: (
        "run_id string, checkpoint string, rule string, kind string, table_name string, "
        "severity string, passed boolean, failed_rows long, sample string, checked_at timestamp"
    ),
    RECONCILIATION: (
        "run_id string, checkpoint string, check_name string, subject string, metric string, "
        "expected decimal(38,2), actual decimal(38,2), passed boolean, detail string, "
        "checked_at timestamp"
    ),
}


def view_name(table: str) -> str:
    """Temporary view a table is registered under for SQL: `silver.claim` is `silver_claim`."""
    return table.replace(".", "_")
