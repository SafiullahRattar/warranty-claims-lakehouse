# Running in Microsoft Fabric

This folder holds the Fabric items of the lakehouse in Fabric's Git source format:

| Item | Folder | What it is |
| --- | --- | --- |
| Lakehouse `warranty_claims` | `warranty_claims.Lakehouse` | Schema enabled Lakehouse that holds every table |
| Environment `warranty_lakehouse` | `warranty_lakehouse.Environment` | Fabric Runtime 2.0 (Spark 4.1, Delta Lake 4.2) plus the `warranty_lakehouse` wheel |
| Notebook `01_bronze` | `notebooks/01_bronze.Notebook` | Appends new source data to Bronze |
| Notebook `02_silver` | `notebooks/02_silver.Notebook` | Conforms Bronze and MERGEs it into Silver |
| Notebook `03_gold` | `notebooks/03_gold.Notebook` | Builds the star schema |
| Notebook `04_quality` | `notebooks/04_quality.Notebook` | The quality gate, for the `silver` or the `gold` checkpoint |

The notebooks are thin. Each one imports the `warranty_lakehouse` package and calls the same
functions that the tests and the CI end-to-end run call, against the `Tables/` and `Files/`
folders of the Lakehouse.

The notebooks name the Lakehouse and Environment by logical id, so the same source binds to
the `warranty_claims` Lakehouse and `warranty_lakehouse` Environment of whichever workspace it
is published to.

## What you need

- A workspace on a Fabric capacity (a Fabric trial capacity works).
- The wheel: run `uv build --wheel` in the repository root. It is written to `dist/`.

## 1. Create the items

Pick one of the two ways.

**A. Publish with fabric-cicd.** This is what the Azure DevOps pipeline does. With the Azure
CLI installed and signed in (`az login`) as a user who is a Contributor of the workspace:

```bash
uv run --only-group deploy python deploy/publish_fabric.py --workspace-id <workspace id> --wheel dist/warranty_claims_lakehouse-0.1.0-py3-none-any.whl
```

It creates the Lakehouse, creates the Environment with the wheel and publishes it, and creates
the four notebooks in a `notebooks` folder. The workspace id is the GUID after `/groups/` in
the workspace URL. Publishing an Environment with a library takes several minutes.

**B. Sync from Git.** Fabric Git integration works with Azure DevOps and GitHub repositories.

1. In an empty workspace, open Workspace settings, Git integration, connect this repository
   with `fabric` as the Git folder, and sync. This creates the Lakehouse, the Environment and
   the notebooks.
2. Open the `warranty_lakehouse` Environment, upload the wheel under **Custom libraries** and
   choose **Publish**.
3. Open each notebook and check that `warranty_claims` is its default Lakehouse and
   `warranty_lakehouse` is its Environment. Attach them if they are not.

## 2. Land source data

Generate the first day of sample data and upload the `landing` folder to the `Files` section
of the Lakehouse, so that the files sit under `Files/landing/crm`, `Files/landing/hr` and
`Files/landing/claimsdb`:

```bash
uv run warranty-lakehouse generate --out data --batch 1
```

Later, `--batch 2` adds one day of changes for an incremental run, and `--batch 3` adds a day
that the quality gate must stop. Upload the `landing` folder again after each one.

To read the claims tables from a SQL Server database that Fabric can reach, set the
`claims_source` parameter to `jdbc` and `key_vault_url` to an Azure Key Vault that holds the
secrets `claims-db-jdbc-url`, `claims-db-user` and `claims-db-password`.
`sqlserver/schema.sql` creates the database.

## 3. Run order

| Step | Notebook | Parameters |
| --- | --- | --- |
| 1 | `01_bronze` | |
| 2 | `02_silver` | |
| 3 | `04_quality` | `checkpoint = "silver"` |
| 4 | `03_gold` | |
| 5 | `04_quality` | `checkpoint = "gold"` |

Each step runs only if the one before it succeeded. `04_quality` fails when a critical rule
fails or a reconciliation check is out of balance, which is what keeps bad data out of Gold.

Run by hand, `01_bronze` starts a new run and the other notebooks continue the latest one. Each
notebook shows its lines of `ops.run_log`, and `04_quality` writes the Markdown report of the
run to `Files/reports`.

Tables appear in the Lakehouse under the schemas `bronze`, `silver`, `gold` and `ops`.

## 4. Schedule it with a Data Factory pipeline

1. Create a pipeline named `nightly_load`.
2. Add five **Notebook** activities for the steps in the table above and connect each to the
   next with the **On success** output.
3. On every activity, add the base parameter `run_id` (String) with this expression, so the
   five notebooks log under one run id:

   ```text
   @concat(formatDateTime(pipeline().TriggerTime, 'yyyyMMdd'), 'T', formatDateTime(pipeline().TriggerTime, 'HHmmss'), 'Z')
   ```

4. On the two `04_quality` activities, add the base parameter `checkpoint` (String): `silver`
   on the first and `gold` on the second.
5. Optional: add a **Semantic model refresh** activity after the last step, so the Power BI
   model moves to the new data only after the Gold gate has passed.
6. Choose **Schedule**, set it to daily at the time the source extracts have landed, and turn
   it on.

A failed gate fails its activity, so the pipeline stops there and the run shows as failed in
the Monitor hub.
