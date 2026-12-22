"""The rules this lakehouse is held to, by checkpoint.

Silver rules run before Gold is built, so a critical failure keeps bad data out of the tables
Power BI reads. Gold rules run on the star schema itself.
"""

from warranty_lakehouse import domain
from warranty_lakehouse.quality.rules import (
    AcceptedValues,
    NotNull,
    Query,
    Relationship,
    RowCondition,
    Rule,
    Severity,
    Unique,
)
from warranty_lakehouse.silver.specs import SILVER_TABLES

_FINAL = domain.sql_list(domain.FINAL_CLAIM_STATUSES)

_KEY_RULES: tuple[Rule, ...] = tuple(
    rule
    for table in SILVER_TABLES
    for rule in (NotNull(table.name, table.key), Unique(table.name, table.key))
)

# Orphans are reported, not blocked: the fact maps them to the Unknown member of a dimension.
_SILVER_RELATIONSHIPS: tuple[Rule, ...] = tuple(
    Relationship(child, column, parent, parent_column, severity=Severity.WARNING)
    for child, column, parent, parent_column in (
        ("silver.case", "account_id", "silver.builder", "account_id"),
        ("silver.case", "contact_id", "silver.homeowner", "contact_id"),
        ("silver.homeowner", "enrolment_number", "silver.home", "enrolment_number"),
        ("silver.employee", "supervisory_org_id", "silver.supervisory_org", "supervisory_org_id"),
        ("silver.home", "builder_account_id", "silver.builder", "account_id"),
        ("silver.claim", "home_id", "silver.home", "home_id"),
        ("silver.claim", "case_id", "silver.case", "case_id"),
        ("silver.claim", "assigned_employee_id", "silver.employee", "employee_id"),
        ("silver.claim_item", "claim_id", "silver.claim", "claim_id"),
        ("silver.inspection", "claim_id", "silver.claim", "claim_id"),
        ("silver.inspection", "inspector_employee_id", "silver.employee", "employee_id"),
        ("silver.payment", "claim_id", "silver.claim", "claim_id"),
    )
)

SILVER_RULES: tuple[Rule, ...] = (
    *_KEY_RULES,
    Unique("silver.claim", "claim_number"),
    Unique("silver.home", "enrolment_number"),
    AcceptedValues("silver.claim", "status", domain.CLAIM_STATUSES),
    AcceptedValues("silver.claim", "coverage_type", domain.COVERAGE_TYPES),
    AcceptedValues("silver.case", "status", domain.CASE_STATUSES),
    AcceptedValues("silver.builder", "licence_status", domain.LICENCE_STATUSES),
    AcceptedValues("silver.employee", "worker_status", domain.WORKER_STATUSES),
    *_SILVER_RELATIONSHIPS,
    Query(
        "silver.payment",
        "payments on a claim do not exceed the claim cap",
        "SELECT c.claim_id, c.claim_number, c.claim_cap_amount, sum(p.amount) AS paid_amount "
        "FROM silver_claim AS c JOIN silver_payment AS p ON p.claim_id = c.claim_id "
        "GROUP BY c.claim_id, c.claim_number, c.claim_cap_amount "
        "HAVING sum(p.amount) > c.claim_cap_amount",
    ),
    RowCondition("silver.payment", "payment amounts are positive", "amount > 0"),
    RowCondition(
        "silver.claim",
        "claims in a final status have a closed date",
        f"status NOT IN {_FINAL} OR closed_date IS NOT NULL",
    ),
    RowCondition(
        "silver.claim",
        "claims still in progress have no closed date",
        f"status IN {_FINAL} OR closed_date IS NULL",
    ),
    RowCondition(
        "silver.claim",
        "claims are not closed before they are reported",
        "closed_date IS NULL OR closed_date >= reported_date",
    ),
    Query(
        "silver.payment",
        "denied claims have no payments",
        "SELECT p.payment_id, p.claim_id, p.amount "
        "FROM silver_payment AS p JOIN silver_claim AS c ON c.claim_id = p.claim_id "
        "WHERE c.status = 'DENIED'",
        severity=Severity.WARNING,
    ),
)

_DIMENSIONS = (
    ("gold.dim_builder", "builder_key", "account_id"),
    ("gold.dim_home", "home_key", "home_id"),
    ("gold.dim_employee", "employee_key", "employee_id"),
    ("gold.dim_date", "date_key", "calendar_date"),
)
_FACT_DIMENSION_KEYS = (
    ("builder_key", "gold.dim_builder", "builder_key"),
    ("home_key", "gold.dim_home", "home_key"),
    ("employee_key", "gold.dim_employee", "employee_key"),
    ("reported_date_key", "gold.dim_date", "date_key"),
)

GOLD_RULES: tuple[Rule, ...] = (
    *(
        rule
        for table, surrogate_key, natural_key in _DIMENSIONS
        for rule in (
            NotNull(table, surrogate_key),
            Unique(table, surrogate_key),
            NotNull(table, natural_key),
            Unique(table, natural_key),
        )
    ),
    NotNull("gold.fact_claim", "claim_id"),
    Unique("gold.fact_claim", "claim_id"),
    *(
        rule
        for column, dimension, key in _FACT_DIMENSION_KEYS
        for rule in (
            NotNull("gold.fact_claim", column),
            Relationship("gold.fact_claim", column, dimension, key),
        )
    ),
    Relationship("gold.fact_claim", "closed_date_key", "gold.dim_date", "date_key"),
    RowCondition(
        "gold.fact_claim",
        "paid amount on a claim fact does not exceed the claim cap",
        "paid_amount <= claim_cap_amount",
    ),
    RowCondition(
        "gold.fact_claim",
        "a claim fact is open exactly when it has no closed date",
        "is_open = (closed_date_key IS NULL)",
    ),
)

RULES_BY_CHECKPOINT: dict[str, tuple[Rule, ...]] = {"silver": SILVER_RULES, "gold": GOLD_RULES}
