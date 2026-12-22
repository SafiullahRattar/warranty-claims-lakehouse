import tomllib
from pathlib import Path

from warranty_lakehouse.bronze.sources import DATABASE_TABLES, FILE_EXTRACTS, DatabaseTable
from warranty_lakehouse.bronze.tsql import changes_query, totals_query
from warranty_lakehouse.generator.model import CLAIMS_TABLES, CRM_COLUMNS, HR_COLUMNS, HR_KEYS
from warranty_lakehouse.packages import DELTA_PACKAGE
from warranty_lakehouse.tables import view_name

PROJECT = Path(__file__).parents[2]


def test_database_tables_match_the_generated_schema():
    for table in DATABASE_TABLES:
        key, columns = CLAIMS_TABLES[table.source_table]
        assert table.key == key
        assert table.amount is None or table.amount in columns


def test_file_extracts_match_the_generated_files():
    delivered = {
        **{f"{name}.csv": ("Id", columns) for name, columns in CRM_COLUMNS.items()},
        **{f"{name}.json": (HR_KEYS[name], columns) for name, columns in HR_COLUMNS.items()},
    }
    assert {extract.file_name for extract in FILE_EXTRACTS} == set(delivered)
    for extract in FILE_EXTRACTS:
        key, columns = delivered[extract.file_name]
        assert extract.key == key
        assert key in columns


def test_view_name_replaces_the_schema_separator():
    assert view_name("silver.claim_item") == "silver_claim_item"


def test_totals_query_filters_by_watermark_inside_the_database():
    payment = DatabaseTable("bronze.claims_payment", "payment", "payment_id", "amount")
    query = totals_query(payment, "2026-11-02 15:59:10")
    assert "COUNT_BIG(*) AS row_count" in query
    assert "SUM(CAST(payment_id AS BIGINT))" in query
    assert "SUM(CAST(amount AS DECIMAL(38, 2)))" in query
    assert query.endswith(
        "FROM warranty.payment WHERE modified_at > "
        "CONVERT(datetime2(0), '2026-11-02T15:59:10', 126)"
    )
    assert "WHERE" not in totals_query(payment, None)


def test_changes_query_reads_a_closed_window():
    home = DatabaseTable("bronze.claims_home", "home", "home_id")
    assert changes_query(home, None, "2026-11-02 15:59:10") == (
        "SELECT * FROM warranty.home WHERE modified_at <= "
        "CONVERT(datetime2(0), '2026-11-02T15:59:10', 126)"
    )
    assert " AND modified_at <= " in changes_query(
        home, "2026-11-01 00:00:00", "2026-11-02 00:00:00"
    )


def test_delta_package_matches_the_pinned_spark_and_delta_versions():
    pyproject = tomllib.loads((PROJECT / "pyproject.toml").read_text(encoding="utf-8"))
    pins = dict(
        requirement.split("==")
        for requirement in pyproject["project"]["optional-dependencies"]["spark"]
    )
    spark_minor = ".".join(pins["pyspark"].split(".")[:2])
    assert f"io.delta:delta-spark_{spark_minor}_2.13:{pins['delta-spark']}" == DELTA_PACKAGE
