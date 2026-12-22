# Power BI semantic model

The Gold layer is a star schema built for a Power BI semantic model in Direct Lake mode. This
folder documents that model: its tables, relationships and measures. There is no `.pbix` or
semantic model file here, because the model has to be created against a Fabric workspace; the
steps at the end take about ten minutes.

## Tables

All five tables are Delta tables in the `gold` schema of the Lakehouse.

| Table | Grain | Key | Role |
| --- | --- | --- | --- |
| `fact_claim` | One row per warranty claim | `claim_id` | Fact |
| `dim_builder` | One row per builder (CRM Account) | `builder_key` | Dimension |
| `dim_home` | One row per enrolled home | `home_key` | Dimension |
| `dim_employee` | One row per worker (HR) | `employee_key` | Dimension |
| `dim_date` | One row per calendar day | `date_key` (yyyymmdd) | Date table |

`dim_builder`, `dim_home` and `dim_employee` each have an Unknown member with key `-1`. A claim
whose builder, home or assessor is missing from the source points at it, so every claim is
counted and the gap is visible in reports as "Unknown builder" or "Unknown employee".

### fact_claim

| Column | Type | Notes |
| --- | --- | --- |
| `claim_id` | int | Key from the claims database. Hide. |
| `claim_number` | string | Shown to users, for example `WC-2026-000123`. |
| `builder_key`, `home_key`, `employee_key` | int | Dimension keys. Hide. `employee_key` is the assigned assessor. |
| `reported_date_key`, `closed_date_key` | int | Date keys. Hide. `closed_date_key` is blank while a claim is open. |
| `status` | string | `OPEN`, `IN_ASSESSMENT`, `INSPECTION_SCHEDULED`, `APPROVED`, `CLOSED`, `DENIED`, `WITHDRAWN`. |
| `coverage_type` | string | `WORKMANSHIP`, `ENVELOPE_AND_SYSTEMS`, `MAJOR_STRUCTURAL`. |
| `intake_channel`, `priority` | string | From the CRM case the claim came from; `Unknown` when there is none. |
| `is_open` | boolean | False once the status is `CLOSED`, `DENIED` or `WITHDRAWN`. |
| `item_count`, `warranted_item_count`, `inspection_count`, `payment_count` | int | Counts of the claim's child rows. |
| `assessed_amount`, `paid_amount`, `claim_cap_amount` | decimal(18,2) | Format as currency. |
| `days_to_resolution` | int | Reported to closed. Blank while open. |
| `days_to_first_inspection` | int | Reported to first completed inspection. Blank when none. |
| `_row_hash`, `_run_id` | string | Load metadata. Leave out of the model. |

The fact is not a snapshot: each claim has one row holding its current state, updated in place
by the nightly MERGE.

### Dimensions

| Table | Attributes |
| --- | --- |
| `dim_builder` | `account_id`, `builder_name`, `licence_number`, `licence_status`, `city`, `province` |
| `dim_home` | `home_id`, `enrolment_number`, `city`, `province`, `postal_code`, `home_type`, `possession_date`, `warranty_start_date`, `sale_price`, `owner_contact_id`, `owner_registered_date` |
| `dim_employee` | `employee_id`, `full_name`, `job_title`, `supervisory_org_id`, `supervisory_org_name`, `manager_employee_id`, `manager_name`, `location`, `hire_date`, `termination_date`, `is_active` |
| `dim_date` | `calendar_date`, `year`, `quarter`, `month`, `month_name`, `year_month`, `day_of_week`, `day_name`, `is_weekend` |

Homeowner names, emails and phone numbers stay in Silver. `dim_home` carries only the owner's
contact id and registration date, so the model has no personal contact details to secure.

Dimensions are Type 1: a changed attribute overwrites the old value and history is not kept.

## Relationships

All relationships are many to one from `fact_claim` to the dimension, single direction.

| From | To | State |
| --- | --- | --- |
| `fact_claim[builder_key]` | `dim_builder[builder_key]` | Active |
| `fact_claim[home_key]` | `dim_home[home_key]` | Active |
| `fact_claim[employee_key]` | `dim_employee[employee_key]` | Active |
| `fact_claim[reported_date_key]` | `dim_date[date_key]` | Active |
| `fact_claim[closed_date_key]` | `dim_date[date_key]` | Inactive |

`dim_date` plays two roles. Reports slice by reported date by default; measures that count by
closed date switch to the inactive relationship with `USERELATIONSHIP`.

The Gold quality rules check what these relationships need: every dimension key is unique and
not null, and every key in the fact exists in its dimension.

## Model settings

- Mark `dim_date` as the date table on `calendar_date`.
- Sort `month_name` by `month` and `day_name` by `day_of_week` (1 is Monday).
- Hide the key columns and set numeric attribute columns such as `year` to "Don't summarize".
- Add a Calendar hierarchy on `dim_date`: `year`, `quarter`, `month_name`, `calendar_date`.

## Measures

[measures.dax](measures.dax) holds the measures as one DAX query, grouped by subject:

| Subject | Measures |
| --- | --- |
| Volume | Claims, Open Claims, Claims Closed, Open Claims at Period End, Claims per Home |
| Timeliness | Average Days to Resolution, Average Days to First Inspection, Claims Resolved within 60 Days %, Average Age of Open Claims (Days) |
| Money | Assessed Amount, Payout, Average Payout per Paid Claim, Claim Cap Used % |
| Outcomes | Denied Claims, Denial Rate %, Warranted Item Rate % |
| Builders | Payout Share of All Builders %, Builder Payout Rank |
| Workload | Open Claims per Assessor |

Payout by builder is `[Payout]` with `dim_builder[builder_name]` on rows.

## Direct Lake

Direct Lake reads the Delta files of the Gold tables straight from OneLake, so the model needs
no import refresh after the nightly load. Notes that shaped the Gold layer:

- **Use Direct Lake on OneLake.** It reads the tables directly and does not fall back to
  DirectQuery through the SQL analytics endpoint.
- **Physical tables only.** Direct Lake on OneLake cannot use SQL views, so the star schema is
  materialised as Delta tables and the model needs no transformation of its own.
- **Simple column types.** The Gold tables hold only integers, decimals, strings, booleans and
  dates. Direct Lake does not support complex Delta types.
- **Matching key types.** Each relationship joins two integer columns of the same type.
- **Unique dimension keys.** A query fails if the one side of a relationship holds duplicates;
  the Gold quality gate checks this before the run is reported as passed.
- **Refresh is metadata only.** A Direct Lake refresh (framing) points the model at the latest
  Delta version. Leave automatic updates on, or add a semantic model refresh activity as the
  last step of the Data Factory pipeline so reports move to the new version only after the Gold
  gate has passed.
- **Small files.** The nightly MERGE rewrites only the files that hold changed rows. Run
  `OPTIMIZE` on the Gold tables from time to time (Lakehouse table maintenance does this) to
  keep the number of Parquet files well inside the Direct Lake guardrails.
- **Capacity.** Direct Lake needs a Fabric capacity (an F SKU or a Fabric trial capacity) and a
  workspace other than My Workspace.

## Create the model

1. Run the nightly load in Fabric so the `gold` tables exist (see [fabric/README.md](../fabric/README.md)).
2. Open the Lakehouse, choose **New semantic model**, name it `Warranty Claims`, and select the
   five `gold` tables.
3. In the model view, create the five relationships above and make the `closed_date_key` one
   inactive.
4. Apply the model settings above.
5. Open DAX query view, paste [measures.dax](measures.dax), run it, and choose
   **Update model with changes**.
6. Build reports on the model in Power BI Desktop or the Fabric portal with a live connection.
