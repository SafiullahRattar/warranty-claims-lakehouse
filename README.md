# Home warranty claims lakehouse

A medallion lakehouse for a new-home warranty program, written in PySpark and Delta Lake and
packaged for Microsoft Fabric. A nightly load brings three sources together:

- **CRM extracts** in Salesforce export shape (Account, Contact and Case as CSV),
- **HR extracts** in Workday report shape (workers and supervisory organizations as JSON),
- a **SQL Server claims database** (homes, claims, claim items, inspections and payments),

and turns them into a star schema for a Power BI semantic model. Every run is incremental after
the first, is logged table by table, and has to pass a data quality and reconciliation gate
before the Gold layer is rebuilt.

The warranty program, its builders, homeowners and staff are invented. All data is synthetic,
produced by the generator in this repository from a fixed seed.

[![CI](https://github.com/SafiullahRattar/warranty-claims-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/SafiullahRattar/warranty-claims-lakehouse/actions/workflows/ci.yml)

## What runs where

| Part | Status |
| --- | --- |
| Data generator, quality rules, Silver specs, report (pure Python) | Unit tested locally and in CI |
| Bronze, Silver, Gold and the quality gate on Spark 4.1 and Delta Lake 4.2 | Tested in CI on every push to `main` and every pull request |
| Full load, incremental load and a gated bad load, reading SQL Server 2022 over JDBC | Run end to end in CI on every push to `main` and every pull request |
| Fabric items in `fabric/` (Lakehouse, Environment, four notebooks) | Provided. Format checked by unit tests. Not run against a Fabric tenant by CI |
| Azure DevOps pipeline (`azure-pipelines.yml`) | Provided. Needs an Azure DevOps project and Fabric workspaces to run |
| Power BI semantic model (`powerbi/`) | Documented with DAX measures. No `.pbix` file |

## Architecture

```mermaid
flowchart LR
    crm["CRM extracts<br/>Salesforce export CSV"]
    hr["HR extracts<br/>Workday report JSON"]
    db[("Claims database<br/>SQL Server")]

    subgraph lakehouse["Lakehouse: Delta tables in OneLake"]
        bronze["Bronze<br/>append only, as delivered"]
        silver["Silver<br/>typed, deduplicated, MERGE"]
        gate1{"Quality gate<br/>silver"}
        gold["Gold<br/>star schema"]
        gate2{"Quality gate<br/>gold"}
        ops["ops<br/>watermarks, run log,<br/>quarantine, results"]
    end

    crm -- "dated folders" --> bronze
    hr -- "dated folders" --> bronze
    db -- "JDBC, modified_at watermark" --> bronze
    bronze --> silver
    silver --> gate1
    gate1 -- "pass" --> gold
    gate1 -- "fail" --> stop["Run stops<br/>exit code 2"]
    gold --> gate2
    gate2 -- "pass" --> pbi["Power BI semantic model<br/>Direct Lake"]
    gate2 -- "fail" --> stop
```

One Python package, `warranty_lakehouse`, holds all the logic. Three things call it:

- the command line entry point, used by tests and CI (`warranty-lakehouse nightly`),
- the Fabric notebooks in `fabric/notebooks`, one per layer plus the gate,
- the tests.

## The nightly load

`warranty-lakehouse nightly` runs five steps and writes a Markdown report:

1. **Bronze.** Append what each source delivered since the last run, every column as a string,
   with `_run_id`, `_ingested_at`, `_source_system`, `_source_object` (the file or table) and
   `_source_watermark`. File extracts are picked up by the date of their folder. The claims
   database is read by `modified_at`, starting 30 minutes behind the stored watermark so a
   transaction that committed late is not missed.
2. **Silver.** Take the Bronze rows that arrived since the last Silver load, cast and
   standardise them, send invalid rows to `ops.quarantine` with the reason, keep the newest
   version of each key, and MERGE. A row is only overwritten by a strictly newer version.
3. **Quality gate, silver.** Evaluate the Silver rules and reconcile extract to Bronze and
   source to Silver. On failure the run stops here.
4. **Gold.** Upsert the builder, home and employee dimensions, rebuild the date dimension, and
   MERGE the claim fact. Only rows whose content changed are rewritten.
5. **Quality gate, gold.** Evaluate the star schema rules and reconcile Silver to Gold.

The first run finds no watermarks and loads everything. Later runs load what changed. The
process exits with 0 when the run passed and 2 when a gate stopped it.

The run prints its reconciliation summary. From the first night of the CI run on SQL Server:

```text
Run 20261222T202601Z: full load, claims source: SQL Server over JDBC
Reconciliation summary
check              subject                    metric                    expected             actual  result
extract to bronze  bronze.claims_claim        row_count                      519                519  pass
extract to bronze  bronze.claims_claim        key_checksum               134,940            134,940  pass
extract to bronze  bronze.claims_payment      amount_total          6,744,571.86       6,744,571.86  pass
source to silver   silver.claim               row_count                      519                519  pass
source to silver   silver.payment             amount_total          6,744,571.86       6,744,571.86  pass
silver to gold     gold.fact_claim            row_count                      517                517  pass
silver to gold     gold.fact_claim            paid_amount           6,742,866.88       6,742,866.88  pass
...
Result: PASSED
```

(Seven of the 50 lines are shown.)

## Data model

### Sources

| Source | Shape | Objects | Incremental by |
| --- | --- | --- | --- |
| CRM | Salesforce export CSV with 18 character Ids and `SystemModstamp` | `Account` (builders), `Contact` (homeowners), `Case` (claim intake) | Extract date folder |
| HR | Workday report JSON (`Report_Entry` array) | `workers`, `supervisory_orgs` | Extract date folder |
| Claims database | SQL Server schema `warranty` | `home`, `claim`, `claim_item`, `inspection`, `payment` | `modified_at` watermark with a lookback window |

Each folder of file extracts carries a `manifest.json` with the row count and a CRC32 key
checksum of every file. For the claims database the same control totals come from a query that
SQL Server runs (`COUNT_BIG`, `SUM` of the key, `SUM` of the amount).

`sqlserver/schema.sql` is the T-SQL DDL of the claims database. The generator writes the seed
and each day's changes as T-SQL scripts.

### Silver

Ten conformed tables, one per source object: `builder`, `homeowner`, `case`, `employee`,
`supervisory_org`, `home`, `claim`, `claim_item`, `inspection`, `payment`. Each is declared in
`silver/specs.py`: target columns with their source column and type, the business key, the
column that orders versions, and row checks.

### Gold

```mermaid
erDiagram
    dim_builder ||--o{ fact_claim : "builder_key"
    dim_home ||--o{ fact_claim : "home_key"
    dim_employee ||--o{ fact_claim : "employee_key"
    dim_date ||--o{ fact_claim : "reported_date_key, closed_date_key"
```

| Table | Grain | Notes |
| --- | --- | --- |
| `gold.fact_claim` | One row per claim | Status, coverage, intake channel, counts of items, inspections and payments, assessed and paid amounts, claim cap, days to resolution, days to first inspection |
| `gold.dim_builder` | One row per builder | From CRM accounts |
| `gold.dim_home` | One row per enrolled home | From the claims database, with the registered owner's contact id from CRM |
| `gold.dim_employee` | One row per worker | From HR, with supervisory organization and manager |
| `gold.dim_date` | One row per day | Key is the date as `yyyymmdd` |

Builder, home and employee keys are integer surrogate keys that stay the same from run to run.
Each of those dimensions has an Unknown member with key -1, so a claim whose builder or
assessor is missing from the source still appears in the fact.

[powerbi/README.md](powerbi/README.md) describes the semantic model: columns, relationships,
model settings and Direct Lake notes. [powerbi/measures.dax](powerbi/measures.dax) holds the
measures, among them open claims, average days to resolution and payout by builder.

### ops

| Table | Holds |
| --- | --- |
| `ops.watermark` | The high watermark of every Bronze and Silver table |
| `ops.run_log` | One line per table and run: rows read, rejected, deduplicated, inserted, updated |
| `ops.extract_control` | Control totals the source reported and totals of the rows that landed |
| `ops.quarantine` | Rows rejected by Silver, as JSON, with the reasons |
| `ops.quality_result` | Every rule result of every run, with a sample of failing rows |
| `ops.reconciliation` | Every reconciliation check of every run |

## Data quality gate

Rules are declared in `quality/catalog.py` and compile to SQL that returns the rows breaking
them. Five kinds:

| Kind | Example |
| --- | --- |
| Not null | `silver.claim.claim_id` is not null |
| Unique | `silver.home.enrolment_number` is unique |
| Accepted values | `silver.claim.status` is one of seven statuses |
| Referential integrity | `gold.fact_claim.builder_key` exists in `gold.dim_builder` |
| Business rule | claims are not closed before they are reported (a row condition); payments on a claim do not exceed the claim cap (a query across tables) |

There are 45 rules at the silver checkpoint and 29 at the gold checkpoint. A rule is
**critical** or a **warning**. A failed critical rule stops the run. Warnings are logged and
reported. Orphan keys in Silver are warnings because the fact maps them to the Unknown member;
the same relationships are critical in Gold.

Reconciliation compares totals that must match exactly:

| Check | Expected | Actual |
| --- | --- | --- |
| Extract to Bronze | Row count, key checksum and amount total the source reported | The rows this run appended |
| Source to Silver | Current totals of the source | Silver plus the rows held in quarantine |
| Silver to Gold | Silver claims, payments, assessed amounts and dimension rows | The claim fact and dimensions |

A check that is out of balance stops the run like a critical rule does.

Results go to the Delta tables `ops.quality_result` and `ops.reconciliation`, and to a Markdown
report per run with the loads, quarantined rows, failed rules with samples, and every
reconciliation line. CI uploads the reports as the `quality-reports` artifact and adds them to
the job summary.

## Dirty data on purpose

The generator plants defects and records each one, so tests can assert what the pipeline did
with it.

| Defect | Where | What the pipeline does |
| --- | --- | --- |
| Exact duplicate rows | CRM Account, Contact, Case | Collapsed in Silver |
| Stale version delivered after a newer one | CRM Account and Case, HR worker | Ignored by the MERGE |
| Dates that do not parse (`2021-02-30`, `0000-00-00`) | CRM Case and Contact, HR worker | Row quarantined; the last good version stays in Silver |
| Status outside the accepted values | CRM Case | Row quarantined |
| Claim closed before it was reported | Claims database | Row quarantined |
| Negative payment | Claims database | Row quarantined |
| Orphan keys (unknown builder, case, worker, organization, enrolment or claim) | All three sources | Warning; the fact points at the Unknown member |
| Payment on a denied claim | Claims database | Warning |
| Late commit stamped before the watermark | Claims database | Picked up by the lookback window |
| Payment that takes a claim past its cap | Claims database, day 3 | Critical rule fails and the gate stops the run |

Three days are generated. Day 1 is the history (30 builders, 450 homes, about 520 claims).
Day 2 is one day of changes. Day 3 contains the cap breach.

## Run it

Requirements: Python 3.12 or later and [uv](https://docs.astral.sh/uv/). Spark runs need Java
17 or 21.

```bash
uv sync
uv run pytest                  # unit tests; Spark tests are skipped when Java or PySpark is missing
uv run ruff check .
uv run warranty-lakehouse generate --out data --batch 1    # look at the source data
```

With Java, on Linux, macOS or WSL:

```bash
uv sync --extra spark
uv run --extra spark pytest                          # adds the Spark and Delta Lake tests
uv run --extra spark bash scripts/e2e.sh files       # three nights, claims tables read from CSV snapshots
```

`scripts/e2e.sh` generates each day, runs the nightly load, and checks that days 1 and 2 pass
and that the gate stops day 3. Reports are written to `reports/`. `scripts/e2e.sh jdbc` does
the same against SQL Server; the workflow in `.github/workflows/ci.yml` shows the setup.

Spark on plain Windows needs extra Hadoop binaries. This project is developed on Windows with
the pure Python tests run locally and everything that needs Spark run in CI.

## Continuous integration

`.github/workflows/ci.yml` runs three jobs on every push to `main` and every pull request:

1. **Lint and unit tests.** `ruff check`, `ruff format --check`, the unit tests, and a build of
   the wheel, uploaded as an artifact.
2. **Spark and Delta Lake tests.** On Java 21 with PySpark 4.1.1 and Delta Lake 4.2.0: the
   Silver conform rules, the MERGE behaviour, stable surrogate keys, and three nights of the
   whole pipeline on file sources, with assertions on quarantine counts, collapsed duplicates,
   warning counts, inserted and updated rows, and the gate stopping the third night. It also
   checks that every name the Fabric notebooks import exists in the package.
3. **End to end on SQL Server.** Starts SQL Server 2022 as a service container, creates the
   claims database from `sqlserver/schema.sql`, and for each of the three days applies the
   generated T-SQL and runs the nightly load over JDBC. Days 1 and 2 must pass and reconcile.
   Day 3 must exit with code 2.

## Microsoft Fabric

`fabric/` holds a Lakehouse, an Environment and four notebooks in Fabric's Git source format
(`notebook-content.py` files that begin with `# Fabric notebook source`, plus a `.platform`
file per item). The notebooks import the wheel built from this repository and call it against
the `Tables/` and `Files/` folders of the Lakehouse. They target Fabric Runtime 2.0, which is
Spark 4.1 and Delta Lake 4.2, the versions CI tests against.

[fabric/README.md](fabric/README.md) has the steps: create the items, land data, the run
order, and the Data Factory pipeline that schedules the load.

## Azure DevOps CI/CD

`azure-pipelines.yml` builds once and promotes the same wheel and Fabric items through three
workspaces:

| Stage | What it does |
| --- | --- |
| build | Lint, unit tests, Spark and Delta Lake tests, build the wheel and publish it as a pipeline artifact |
| dev | Publish to the dev workspace |
| test | Publish to the test workspace, after approval |
| prod | Publish to the prod workspace, after approval |

Each deployment stage is a deployment job bound to an Azure DevOps environment and runs
`deploy/publish_fabric.py`, which uses Microsoft's
[fabric-cicd](https://microsoft.github.io/fabric-cicd/) library to publish the Lakehouse, the
Environment with the wheel, and the notebooks. Deployment stages run only for `main`.

To use it, create in the Azure DevOps project:

- three environments, `warranty-lakehouse-dev`, `warranty-lakehouse-test` and
  `warranty-lakehouse-prod`, with an **Approvals** check on test and prod,
- three service connections, `fabric-dev`, `fabric-test` and `fabric-prod`, whose identities
  are Contributors of their Fabric workspace,
- three variable groups with the same names as the environments, each holding
  `fabricWorkspaceId`.

Bump `version` in `pyproject.toml` with each release, so every deployed wheel can be told
apart.

## Design decisions

- **One package, thin notebooks.** Logic in notebooks cannot be unit tested or reviewed well.
  Here the notebooks are a few lines each, and the code they call is the code CI runs.
- **No hard dependencies in the wheel.** Fabric supplies PySpark and Delta Lake, so the wheel
  must not pull its own. They are pinned in the `spark` extra for CI and local runs, at the
  versions of Fabric Runtime 2.0.
- **Bronze is strings.** A source that sends `2021-02-30` should not break ingestion. Bronze
  keeps what was delivered. Silver casts with `try_cast`, and a value that does not parse
  becomes a quarantine reason, never a silent null.
- **Quarantine, do not drop.** Rejected rows are kept as JSON with their reasons, and the
  source to Silver reconciliation counts them, so nothing can disappear between the two.
- **MERGE on version, not on arrival.** Silver updates a row only when the incoming version is
  newer by the source's own modification stamp. Re-read rows, duplicates and late-arriving old
  versions change nothing, so a load can be repeated safely.
- **Watermark with a lookback.** Reading strictly after the last `modified_at` loses rows that
  commit late. The lookback window re-reads a little and the MERGE discards what it already has.
- **Control totals from the source.** Reconciliation compares against what the source says it
  sent (manifest or a query run by the database), not against a second read by the same code.
- **Two gates.** The silver gate runs before Gold is built, so data that fails never reaches
  the tables reports read. The gate does not roll Silver back: after a failed run Silver is
  ahead of Gold, the report says why, and the next run passes once the source is corrected.
- **Type 1 dimensions with stable keys.** A natural key keeps its surrogate key for good, so
  the fact never needs re-keying. History of attribute changes is not kept.
- **Fact recomputed, changed rows merged.** Every run recomputes the claim fact from Silver and
  compares row hashes, so a claim that pointed at the Unknown member picks up its builder once
  that record arrives, and Delta rewrites only the files with changed rows.
- **Homeowner contact details stop at Silver.** Gold carries only the owner's contact id.
- **Path based tables.** Tables are read and written by path under one root
  (`Tables/<schema>/<table>`), so the same code runs on a local folder in CI and on OneLake.

## Versions

| Component | Version |
| --- | --- |
| Python | 3.12 or later (CI runs 3.13, as Fabric Runtime 2.0 does) |
| PySpark | 4.1.1 |
| delta-spark | 4.2.0 (`io.delta:delta-spark_4.1_2.13:4.2.0`) |
| SQL Server JDBC driver | `com.microsoft.sqlserver:mssql-jdbc:13.6.3.jre11` |
| SQL Server in CI | `mcr.microsoft.com/mssql/server:2022-latest` |
| pytest, ruff | 9.2.0, 0.17.8 |
| fabric-cicd (deployment only) | 1.6.0 |

## Repository layout

```text
src/warranty_lakehouse/
  generator/      synthetic CRM, HR and claims data with planted defects
  bronze/         sources, T-SQL for the claims database, ingestion
  silver/         table specs, conform, MERGE load
  gold/           star schema queries and build
  quality/        rules, catalog, reconciliation, gate, report
  pipeline.py     the nightly load
  cli.py          warranty-lakehouse generate | nightly
sqlserver/        T-SQL schema of the claims database
fabric/           Lakehouse, Environment and notebooks in Fabric Git format
powerbi/          semantic model documentation and DAX measures
deploy/           fabric-cicd publish script used by the Azure DevOps pipeline
scripts/e2e.sh    three day end-to-end run
.github/workflows/ci.yml    GitHub Actions workflow
azure-pipelines.yml         Azure DevOps pipeline, with its stage template in azure-pipelines/
tests/unit/       pure Python tests
tests/spark/      Spark and Delta Lake tests
```

## Licence

MIT. See [LICENSE](LICENSE).
