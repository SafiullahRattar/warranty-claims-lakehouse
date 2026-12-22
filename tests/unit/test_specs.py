from warranty_lakehouse.bronze.sources import BRONZE_TABLES, DATABASE_TABLES
from warranty_lakehouse.generator.model import CLAIMS_TABLES, CRM_COLUMNS, HR_COLUMNS
from warranty_lakehouse.silver.specs import SILVER_TABLES


def test_every_bronze_table_feeds_exactly_one_silver_table():
    assert sorted(table.source for table in SILVER_TABLES) == sorted(BRONZE_TABLES)


def test_key_and_ordering_columns_are_required():
    for table in SILVER_TABLES:
        columns = {column.name: column for column in table.columns}
        assert columns[table.key].required, table.name
        assert columns[table.order_by].required, table.name
        assert columns[table.order_by].dtype == "timestamp", table.name


def test_silver_columns_read_columns_the_sources_deliver():
    delivered = {
        "bronze.crm_account": CRM_COLUMNS["Account"],
        "bronze.crm_contact": CRM_COLUMNS["Contact"],
        "bronze.crm_case": CRM_COLUMNS["Case"],
        "bronze.hr_worker": HR_COLUMNS["workers"],
        "bronze.hr_supervisory_org": HR_COLUMNS["supervisory_orgs"],
        **{table.table: CLAIMS_TABLES[table.source_table][1] for table in DATABASE_TABLES},
    }
    for table in SILVER_TABLES:
        missing = {column.source for column in table.columns} - set(delivered[table.source])
        assert not missing, f"{table.name} reads {missing}"
