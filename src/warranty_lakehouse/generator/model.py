"""Data structures shared by the simulation and the writers."""

from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Literal

type Value = str | int | bool | Decimal | date | datetime | None
type Row = dict[str, Value]

CRM_COLUMNS: dict[str, tuple[str, ...]] = {
    "Account": (
        "Id", "Name", "Type", "Builder_Licence_Number__c", "Licence_Status__c", "BillingCity",
        "BillingState", "BillingPostalCode", "Phone", "CreatedDate", "SystemModstamp", "IsDeleted",
    ),
    "Contact": (
        "Id", "FirstName", "LastName", "Email", "Phone", "MailingCity", "MailingState",
        "MailingPostalCode", "Enrolment_Number__c", "CreatedDate", "SystemModstamp", "IsDeleted",
    ),
    "Case": (
        "Id", "CaseNumber", "AccountId", "ContactId", "Enrolment_Number__c", "Subject",
        "Coverage_Type__c", "Origin", "Priority", "Status", "CreatedDate", "ClosedDate",
        "SystemModstamp", "IsDeleted",
    ),
}  # fmt: skip

HR_COLUMNS: dict[str, tuple[str, ...]] = {
    "workers": (
        "Employee_ID", "Legal_Name", "Business_Title", "Supervisory_Organization",
        "Manager_Employee_ID", "Location", "Work_Email", "Hire_Date", "Termination_Date",
        "Worker_Status", "Last_Functionally_Updated",
    ),
    "supervisory_orgs": (
        "Organization_Reference_ID", "Organization_Name", "Superior_Organization_ID",
        "Manager_Employee_ID", "Inactive", "Last_Functionally_Updated",
    ),
}  # fmt: skip
HR_KEYS = {"workers": "Employee_ID", "supervisory_orgs": "Organization_Reference_ID"}

# Table name to (primary key, columns), in the order foreign keys need for inserts.
CLAIMS_TABLES: dict[str, tuple[str, tuple[str, ...]]] = {
    "home": (
        "home_id",
        (
            "home_id", "enrolment_number", "builder_account_id", "street_address", "city",
            "province", "postal_code", "home_type", "possession_date", "warranty_start_date",
            "sale_price", "modified_at",
        ),
    ),
    "claim": (
        "claim_id",
        (
            "claim_id", "claim_number", "home_id", "case_id", "coverage_type", "status",
            "reported_date", "closed_date", "assigned_worker_id", "claim_cap_amount",
            "modified_at",
        ),
    ),
    "claim_item": (
        "claim_item_id",
        (
            "claim_item_id", "claim_id", "defect_code", "defect_category", "description",
            "severity", "assessed_amount", "is_warranted", "modified_at",
        ),
    ),
    "inspection": (
        "inspection_id",
        (
            "inspection_id", "claim_id", "inspector_worker_id", "scheduled_date",
            "completed_date", "outcome", "modified_at",
        ),
    ),
    "payment": (
        "payment_id",
        ("payment_id", "claim_id", "payment_date", "amount", "payee_type", "method", "modified_at"),
    ),
}  # fmt: skip


@dataclass(frozen=True)
class Change:
    """One insert or update applied to the claims database during a batch."""

    op: Literal["insert", "update"]
    row: Row


@dataclass(frozen=True)
class Defect:
    """A deliberate data problem, recorded so tests can check the pipeline catches it."""

    batch: int
    source: str
    key: str
    kind: str


@dataclass(frozen=True)
class Batch:
    """Everything the three source systems hand over for one business day."""

    number: int
    extract_date: date
    crm: dict[str, list[Row]]
    hr: dict[str, list[Row]]
    claims_changes: dict[str, list[Change]]
    claims_snapshot: dict[str, list[Row]]
    defects: tuple[Defect, ...]


@dataclass
class Table:
    """Rows of one table by primary key, remembering what changed since the last drain."""

    key: str
    rows: dict[Value, Row] = field(default_factory=dict)
    _inserted: list[Value] = field(default_factory=list)
    _updated: list[Value] = field(default_factory=list)

    def put(self, row: Row) -> Row:
        key = row[self.key]
        if key not in self.rows:
            self._inserted.append(key)
        elif key not in self._inserted and key not in self._updated:
            self._updated.append(key)
        self.rows[key] = row
        return row

    def drain(self) -> list[Change]:
        changes = [Change("insert", dict(self.rows[key])) for key in self._inserted]
        changes += [Change("update", dict(self.rows[key])) for key in self._updated]
        self._inserted, self._updated = [], []
        return changes

    def snapshot(self) -> list[Row]:
        return [dict(row) for row in self.rows.values()]
