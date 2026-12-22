"""What Bronze ingests: file extracts from the CRM and HR systems, and claims database tables."""

from dataclasses import dataclass


@dataclass(frozen=True)
class FileExtract:
    """A file that lands once per extract date under `<landing>/<system>/<date>/`."""

    table: str
    system: str
    file_name: str
    key: str

    @property
    def glob(self) -> str:
        return f"{self.system}/*/{self.file_name}"


@dataclass(frozen=True)
class DatabaseTable:
    """A claims database table read incrementally by its modified_at column."""

    table: str
    source_table: str
    key: str
    amount: str | None = None


FILE_EXTRACTS = (
    FileExtract("bronze.crm_account", "crm", "Account.csv", "Id"),
    FileExtract("bronze.crm_contact", "crm", "Contact.csv", "Id"),
    FileExtract("bronze.crm_case", "crm", "Case.csv", "Id"),
    FileExtract("bronze.hr_worker", "hr", "workers.json", "Employee_ID"),
    FileExtract(
        "bronze.hr_supervisory_org", "hr", "supervisory_orgs.json", "Organization_Reference_ID"
    ),
)

DATABASE_TABLES = (
    DatabaseTable("bronze.claims_home", "home", "home_id"),
    DatabaseTable("bronze.claims_claim", "claim", "claim_id"),
    DatabaseTable("bronze.claims_claim_item", "claim_item", "claim_item_id", "assessed_amount"),
    DatabaseTable("bronze.claims_inspection", "inspection", "inspection_id"),
    DatabaseTable("bronze.claims_payment", "payment", "payment_id", "amount"),
)

BRONZE_TABLES = tuple(source.table for source in (*FILE_EXTRACTS, *DATABASE_TABLES))
