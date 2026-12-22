"""The star schema, written as queries over the Silver views.

One fact, `gold.fact_claim`, at the grain of one row per warranty claim, with the builder, home,
employee and date dimensions around it.
"""

from dataclasses import dataclass, field

from warranty_lakehouse.domain import FINAL_CLAIM_STATUSES, sql_list

UNKNOWN_KEY = -1


@dataclass(frozen=True)
class Dimension:
    """A dimension with a stable integer surrogate key and an Unknown member (key -1)."""

    table: str
    surrogate_key: str
    natural_key: str
    query: str
    # Attribute values of the Unknown member; attributes not listed are null.
    unknown: dict[str, object] = field(default_factory=dict)


DIM_BUILDER = Dimension(
    table="gold.dim_builder",
    surrogate_key="builder_key",
    natural_key="account_id",
    query="""
        SELECT account_id, builder_name, licence_number, licence_status, city, province
        FROM silver_builder
    """,
    unknown={"account_id": "UNKNOWN", "builder_name": "Unknown builder"},
)

# Homeowner contact details stay in Silver: the dimension only says whether an owner is
# registered and since when.
DIM_HOME = Dimension(
    table="gold.dim_home",
    surrogate_key="home_key",
    natural_key="home_id",
    query="""
        WITH owner AS (
            SELECT enrolment_number, contact_id, created_at,
                   row_number() OVER (
                       PARTITION BY enrolment_number ORDER BY system_modstamp DESC, contact_id
                   ) AS recency
            FROM silver_homeowner
            WHERE enrolment_number IS NOT NULL
        )
        SELECT h.home_id, h.enrolment_number, h.city, h.province, h.postal_code, h.home_type,
               h.possession_date, h.warranty_start_date, h.sale_price,
               o.contact_id AS owner_contact_id,
               cast(o.created_at AS date) AS owner_registered_date
        FROM silver_home AS h
        LEFT JOIN owner AS o ON o.enrolment_number = h.enrolment_number AND o.recency = 1
    """,
    unknown={"home_id": UNKNOWN_KEY, "enrolment_number": "UNKNOWN"},
)

DIM_EMPLOYEE = Dimension(
    table="gold.dim_employee",
    surrogate_key="employee_key",
    natural_key="employee_id",
    query="""
        SELECT e.employee_id, e.full_name, e.job_title, e.supervisory_org_id,
               o.supervisory_org_name, e.manager_employee_id, m.full_name AS manager_name,
               e.location, e.hire_date, e.termination_date,
               e.worker_status = 'Active' AS is_active
        FROM silver_employee AS e
        LEFT JOIN silver_supervisory_org AS o ON o.supervisory_org_id = e.supervisory_org_id
        LEFT JOIN silver_employee AS m ON m.employee_id = e.manager_employee_id
    """,
    unknown={"employee_id": "UNKNOWN", "full_name": "Unknown employee"},
)

DIMENSIONS = (DIM_BUILDER, DIM_HOME, DIM_EMPLOYEE)

DIM_DATE = "gold.dim_date"
# Every day of every calendar year that a claim was reported or closed in.
DIM_DATE_QUERY = """
    WITH bounds AS (
        SELECT make_date(year(min(reported_date)), 1, 1) AS first_day,
               make_date(year(greatest(max(reported_date), max(closed_date))), 12, 31) AS last_day
        FROM silver_claim
    ),
    days AS (
        SELECT explode(sequence(first_day, last_day, interval 1 day)) AS calendar_date FROM bounds
    )
    SELECT cast(date_format(calendar_date, 'yyyyMMdd') AS int) AS date_key,
           calendar_date,
           year(calendar_date) AS year,
           quarter(calendar_date) AS quarter,
           month(calendar_date) AS month,
           date_format(calendar_date, 'MMMM') AS month_name,
           date_format(calendar_date, 'yyyy-MM') AS year_month,
           weekday(calendar_date) + 1 AS day_of_week,
           date_format(calendar_date, 'EEEE') AS day_name,
           weekday(calendar_date) >= 5 AS is_weekend
    FROM days
"""

FACT_CLAIM = "gold.fact_claim"
FACT_CLAIM_KEY = "claim_id"
# Claims whose builder, home or employee is missing from Silver point at the Unknown member,
# so no claim drops out of the fact.
FACT_CLAIM_QUERY = f"""
    WITH items AS (
        SELECT claim_id, count(*) AS item_count, count_if(is_warranted) AS warranted_item_count,
               sum(assessed_amount) AS assessed_amount
        FROM silver_claim_item
        GROUP BY claim_id
    ),
    payments AS (
        SELECT claim_id, count(*) AS payment_count, sum(amount) AS paid_amount
        FROM silver_payment
        GROUP BY claim_id
    ),
    inspections AS (
        SELECT claim_id, count(*) AS inspection_count,
               min(completed_date) AS first_inspection_date
        FROM silver_inspection
        GROUP BY claim_id
    )
    SELECT c.claim_id,
           c.claim_number,
           coalesce(b.builder_key, {UNKNOWN_KEY}) AS builder_key,
           coalesce(h.home_key, {UNKNOWN_KEY}) AS home_key,
           coalesce(e.employee_key, {UNKNOWN_KEY}) AS employee_key,
           cast(date_format(c.reported_date, 'yyyyMMdd') AS int) AS reported_date_key,
           cast(date_format(c.closed_date, 'yyyyMMdd') AS int) AS closed_date_key,
           c.status,
           c.coverage_type,
           coalesce(k.origin, 'Unknown') AS intake_channel,
           coalesce(k.priority, 'Unknown') AS priority,
           c.status NOT IN {sql_list(FINAL_CLAIM_STATUSES)} AS is_open,
           cast(coalesce(i.item_count, 0) AS int) AS item_count,
           cast(coalesce(i.warranted_item_count, 0) AS int) AS warranted_item_count,
           cast(coalesce(n.inspection_count, 0) AS int) AS inspection_count,
           cast(coalesce(p.payment_count, 0) AS int) AS payment_count,
           cast(coalesce(i.assessed_amount, 0) AS decimal(18,2)) AS assessed_amount,
           cast(coalesce(p.paid_amount, 0) AS decimal(18,2)) AS paid_amount,
           c.claim_cap_amount,
           datediff(c.closed_date, c.reported_date) AS days_to_resolution,
           datediff(n.first_inspection_date, c.reported_date) AS days_to_first_inspection
    FROM silver_claim AS c
    LEFT JOIN silver_home AS sh ON sh.home_id = c.home_id
    LEFT JOIN gold_dim_home AS h ON h.home_id = c.home_id
    LEFT JOIN gold_dim_builder AS b ON b.account_id = sh.builder_account_id
    LEFT JOIN gold_dim_employee AS e ON e.employee_id = c.assigned_employee_id
    LEFT JOIN silver_case AS k ON k.case_id = c.case_id
    LEFT JOIN items AS i ON i.claim_id = c.claim_id
    LEFT JOIN payments AS p ON p.claim_id = c.claim_id
    LEFT JOIN inspections AS n ON n.claim_id = c.claim_id
"""

GOLD_TABLES = (*(dimension.table for dimension in DIMENSIONS), DIM_DATE, FACT_CLAIM)
