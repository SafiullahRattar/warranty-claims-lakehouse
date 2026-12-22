"""Declarative definition of every Silver table.

Each table names its Bronze source, its business key, the column that says which version of a
row is newest, how every column is typed, and the row checks a record must pass. Rows that
fail are written to the quarantine table instead of Silver.
"""

from dataclasses import dataclass
from typing import Literal

from warranty_lakehouse import domain


@dataclass(frozen=True)
class Column:
    """One conformed column: where it comes from in Bronze and what type it becomes."""

    name: str
    source: str
    dtype: str = "string"
    required: bool = False
    normalise: Literal["upper", "lower"] | None = None


@dataclass(frozen=True)
class Check:
    """A row is rejected with `reason` when `condition` is false (null passes)."""

    reason: str
    condition: str


@dataclass(frozen=True)
class SilverTable:
    name: str
    source: str
    key: str
    order_by: str
    columns: tuple[Column, ...]
    checks: tuple[Check, ...] = ()

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(column.name for column in self.columns)


def _accepted(column: str, values: tuple[str, ...]) -> Check:
    return Check(f"{column}_not_accepted", f"{column} IN {domain.sql_list(values)}")


_MONEY = "decimal(12,2)"

SILVER_TABLES = (
    SilverTable(
        name="silver.builder",
        source="bronze.crm_account",
        key="account_id",
        order_by="system_modstamp",
        columns=(
            Column("account_id", "Id", required=True),
            Column("builder_name", "Name", required=True),
            Column("licence_number", "Builder_Licence_Number__c"),
            Column("licence_status", "Licence_Status__c"),
            Column("city", "BillingCity"),
            Column("province", "BillingState", normalise="upper"),
            Column("postal_code", "BillingPostalCode", normalise="upper"),
            Column("phone", "Phone"),
            Column("created_at", "CreatedDate", "timestamp", required=True),
            Column("system_modstamp", "SystemModstamp", "timestamp", required=True),
            Column("is_deleted", "IsDeleted", "boolean"),
        ),
        checks=(_accepted("licence_status", domain.LICENCE_STATUSES),),
    ),
    SilverTable(
        name="silver.homeowner",
        source="bronze.crm_contact",
        key="contact_id",
        order_by="system_modstamp",
        columns=(
            Column("contact_id", "Id", required=True),
            Column("first_name", "FirstName"),
            Column("last_name", "LastName", required=True),
            Column("email", "Email", normalise="lower"),
            Column("phone", "Phone"),
            Column("city", "MailingCity"),
            Column("province", "MailingState", normalise="upper"),
            Column("postal_code", "MailingPostalCode", normalise="upper"),
            Column("enrolment_number", "Enrolment_Number__c"),
            Column("created_at", "CreatedDate", "timestamp", required=True),
            Column("system_modstamp", "SystemModstamp", "timestamp", required=True),
            Column("is_deleted", "IsDeleted", "boolean"),
        ),
    ),
    SilverTable(
        name="silver.case",
        source="bronze.crm_case",
        key="case_id",
        order_by="system_modstamp",
        columns=(
            Column("case_id", "Id", required=True),
            Column("case_number", "CaseNumber", required=True),
            Column("account_id", "AccountId"),
            Column("contact_id", "ContactId"),
            Column("enrolment_number", "Enrolment_Number__c"),
            Column("subject", "Subject"),
            Column("coverage_type", "Coverage_Type__c", normalise="upper"),
            Column("origin", "Origin"),
            Column("priority", "Priority"),
            Column("status", "Status", required=True),
            Column("created_at", "CreatedDate", "timestamp", required=True),
            Column("closed_at", "ClosedDate", "timestamp"),
            Column("system_modstamp", "SystemModstamp", "timestamp", required=True),
            Column("is_deleted", "IsDeleted", "boolean"),
        ),
        checks=(
            _accepted("status", domain.CASE_STATUSES),
            _accepted("coverage_type", domain.COVERAGE_TYPES),
        ),
    ),
    SilverTable(
        name="silver.employee",
        source="bronze.hr_worker",
        key="employee_id",
        order_by="last_updated_at",
        columns=(
            Column("employee_id", "Employee_ID", required=True),
            Column("full_name", "Legal_Name", required=True),
            Column("job_title", "Business_Title"),
            Column("supervisory_org_id", "Supervisory_Organization"),
            Column("manager_employee_id", "Manager_Employee_ID"),
            Column("location", "Location"),
            Column("work_email", "Work_Email", normalise="lower"),
            Column("hire_date", "Hire_Date", "date", required=True),
            Column("termination_date", "Termination_Date", "date"),
            Column("worker_status", "Worker_Status", required=True),
            Column("last_updated_at", "Last_Functionally_Updated", "timestamp", required=True),
        ),
        checks=(
            _accepted("worker_status", domain.WORKER_STATUSES),
            Check("terminated_before_hired", "termination_date >= hire_date"),
        ),
    ),
    SilverTable(
        name="silver.supervisory_org",
        source="bronze.hr_supervisory_org",
        key="supervisory_org_id",
        order_by="last_updated_at",
        columns=(
            Column("supervisory_org_id", "Organization_Reference_ID", required=True),
            Column("supervisory_org_name", "Organization_Name", required=True),
            Column("superior_org_id", "Superior_Organization_ID"),
            Column("manager_employee_id", "Manager_Employee_ID"),
            Column("is_inactive", "Inactive", "boolean"),
            Column("last_updated_at", "Last_Functionally_Updated", "timestamp", required=True),
        ),
    ),
    SilverTable(
        name="silver.home",
        source="bronze.claims_home",
        key="home_id",
        order_by="modified_at",
        columns=(
            Column("home_id", "home_id", "int", required=True),
            Column("enrolment_number", "enrolment_number", required=True),
            Column("builder_account_id", "builder_account_id"),
            Column("street_address", "street_address"),
            Column("city", "city"),
            Column("province", "province", normalise="upper"),
            Column("postal_code", "postal_code", normalise="upper"),
            Column("home_type", "home_type", normalise="upper"),
            Column("possession_date", "possession_date", "date", required=True),
            Column("warranty_start_date", "warranty_start_date", "date", required=True),
            Column("sale_price", "sale_price", _MONEY),
            Column("modified_at", "modified_at", "timestamp", required=True),
        ),
        checks=(
            Check("warranty_starts_before_possession", "warranty_start_date >= possession_date"),
        ),
    ),
    SilverTable(
        name="silver.claim",
        source="bronze.claims_claim",
        key="claim_id",
        order_by="modified_at",
        columns=(
            Column("claim_id", "claim_id", "int", required=True),
            Column("claim_number", "claim_number", required=True),
            Column("home_id", "home_id", "int", required=True),
            Column("case_id", "case_id"),
            Column("coverage_type", "coverage_type", required=True, normalise="upper"),
            Column("status", "status", required=True, normalise="upper"),
            Column("reported_date", "reported_date", "date", required=True),
            Column("closed_date", "closed_date", "date"),
            Column("assigned_employee_id", "assigned_worker_id"),
            Column("claim_cap_amount", "claim_cap_amount", _MONEY, required=True),
            Column("modified_at", "modified_at", "timestamp", required=True),
        ),
        checks=(
            _accepted("status", domain.CLAIM_STATUSES),
            _accepted("coverage_type", domain.COVERAGE_TYPES),
            Check("closed_before_reported", "closed_date >= reported_date"),
            Check("claim_cap_not_positive", "claim_cap_amount > 0"),
        ),
    ),
    SilverTable(
        name="silver.claim_item",
        source="bronze.claims_claim_item",
        key="claim_item_id",
        order_by="modified_at",
        columns=(
            Column("claim_item_id", "claim_item_id", "int", required=True),
            Column("claim_id", "claim_id", "int", required=True),
            Column("defect_code", "defect_code"),
            Column("defect_category", "defect_category"),
            Column("description", "description"),
            Column("severity", "severity", normalise="upper"),
            Column("assessed_amount", "assessed_amount", _MONEY, required=True),
            Column("is_warranted", "is_warranted", "boolean", required=True),
            Column("modified_at", "modified_at", "timestamp", required=True),
        ),
        checks=(
            _accepted("severity", domain.ITEM_SEVERITIES),
            Check("negative_assessed_amount", "assessed_amount >= 0"),
        ),
    ),
    SilverTable(
        name="silver.inspection",
        source="bronze.claims_inspection",
        key="inspection_id",
        order_by="modified_at",
        columns=(
            Column("inspection_id", "inspection_id", "int", required=True),
            Column("claim_id", "claim_id", "int", required=True),
            Column("inspector_employee_id", "inspector_worker_id"),
            Column("scheduled_date", "scheduled_date", "date", required=True),
            Column("completed_date", "completed_date", "date"),
            Column("outcome", "outcome", normalise="upper"),
            Column("modified_at", "modified_at", "timestamp", required=True),
        ),
        checks=(_accepted("outcome", domain.INSPECTION_OUTCOMES),),
    ),
    SilverTable(
        name="silver.payment",
        source="bronze.claims_payment",
        key="payment_id",
        order_by="modified_at",
        columns=(
            Column("payment_id", "payment_id", "int", required=True),
            Column("claim_id", "claim_id", "int", required=True),
            Column("payment_date", "payment_date", "date", required=True),
            Column("amount", "amount", _MONEY, required=True),
            Column("payee_type", "payee_type", normalise="upper"),
            Column("method", "method", normalise="upper"),
            Column("modified_at", "modified_at", "timestamp", required=True),
        ),
        checks=(
            Check("non_positive_amount", "amount > 0"),
            _accepted("payee_type", domain.PAYEE_TYPES),
            _accepted("method", domain.PAYMENT_METHODS),
        ),
    ),
)

SILVER_BY_NAME = {table.name: table for table in SILVER_TABLES}
