"""T-SQL sent to the claims database through Spark JDBC."""

from warranty_lakehouse.bronze.sources import DatabaseTable

SOURCE_SCHEMA = "warranty"


def _timestamp(value: str) -> str:
    """A `YYYY-MM-DD HH:MM:SS` watermark as an unambiguous datetime2 literal."""
    return f"CONVERT(datetime2(0), '{value.replace(' ', 'T')}', 126)"


def _window(low: str | None, high: str | None) -> str:
    bounds = []
    if low is not None:
        bounds.append(f"modified_at > {_timestamp(low)}")
    if high is not None:
        bounds.append(f"modified_at <= {_timestamp(high)}")
    return f" WHERE {' AND '.join(bounds)}" if bounds else ""


def totals_query(table: DatabaseTable, low: str | None) -> str:
    """Control totals for the rows modified after `low`, computed by SQL Server itself."""
    amount = f"SUM(CAST({table.amount} AS DECIMAL(38, 2)))" if table.amount else "NULL"
    return (
        "SELECT COUNT_BIG(*) AS row_count, "
        f"COALESCE(SUM(CAST({table.key} AS BIGINT)), 0) AS key_checksum, "
        f"CAST(COALESCE({amount}, 0) AS DECIMAL(38, 2)) AS amount_total, "
        "CONVERT(varchar(19), MAX(modified_at), 120) AS high_watermark "
        f"FROM {SOURCE_SCHEMA}.{table.source_table}{_window(low, None)}"
    )


def changes_query(table: DatabaseTable, low: str | None, high: str) -> str:
    """Rows modified after `low`, up to and including `high`."""
    return f"SELECT * FROM {SOURCE_SCHEMA}.{table.source_table}{_window(low, high)}"
