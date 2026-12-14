# Hands-on setup guide: Databricks and ADF (DEV)

A beginner-friendly walkthrough of everything done by hand to get the DEV
environment running end to end. The code side (notebooks, jobs, CI/CD) is
deployed by GitHub. These steps cover what only a person can do in Azure,
Databricks and Azure Data Factory (ADF).

Each step says how to check it worked (✅) and what to do if it fails (❌).

**DEV environment used in this project**

| Thing | Value |
|---|---|
| Databricks catalog | `ecom_dev` |
| Storage account | `ecomadls27` |
| Landing external location | `ecom_dev_landing` → `abfss://ecom@ecomadls27.dfs.core.windows.net/retail_sales/landing` |
| GitHub deploy identity | service principal `app-ecom-github` (client ID in repo variable `DEV_AZURE_CLIENT_ID`) |
| Data factory | `adfecom27` (managed identity application ID `37a2aa9f-128c-47b4-8110-efd03550d4eb`) |

## Words you'll meet

- **Workspace**: your Databricks website, where notebooks and jobs live.
- **Unity Catalog**: Databricks' way to organise data as *catalog → schema → table*, for example `ecom_dev.silver.retail_sales`.
- **Schema**: a folder of tables. We use `bronze` (raw copy), `silver` (cleaned), `gold` (reports) and `ops` (bookkeeping).
- **Service principal**: a "robot user" without a password. GitHub Actions signs in as one to deploy.
- **Managed identity**: a robot account that Azure creates automatically for a resource, such as the data factory.
- **Storage credential**: tells Databricks *how* to sign in to Azure storage.
- **External location**: tells Databricks *which* storage folder it may use, and with which credential. The code finds the landing folder by the location's name.
- **Job / task**: a job is a saved recipe Databricks runs. Each task inside it runs one notebook.
- **Bundle**: the YAML in `databricks.yml`, `config/` and `resources/` that describes the jobs. GitHub deploys it. Jobs it deploys show *"Managed by Declarative Automation Bundles"* and can't be edited in the UI; change the YAML instead.
- **Data quality (DQ) rule**: a check on each row. Failing rows go to a quarantine table.
- **Revision**: a corrected re-delivery of a day's file. The newest revision wins.
- **Linked service**: ADF's saved connection to another system.
- **ADF pipeline / activity / trigger**: a flow of steps in ADF, one step in it, and what starts it.

> 💡 A notebook cell only shows the result of its **last** query. Run each
> query below on its own, or in the SQL Editor.

---

## Part A: Databricks (DEV)

### Step 1: Check the code reached Databricks
1. GitHub → **Actions** → newest **Deploy Databricks Bundle to DEV** run → green tick.
2. Databricks → **Jobs & Pipelines** → search `ecom`. You should see `[dev …] ecom-setup-schemas` and `[dev …] ecom-retail-sales-pipeline`. The `[dev …]` prefix is added by development mode.

❌ Red deploy: open the red step and read its last lines.

### Step 2: Make sure Databricks can reach the landing folder
1. **Catalog → External data → External locations → `ecom_dev_landing` → Test connection.** Every check should be green.
2. If it's missing, create it:
   - **Credential**: *External data → Credentials → Create credential* → Azure Managed Identity → the Resource ID of your *Access Connector for Azure Databricks*.
   - **Azure role**: on the storage account → **Access control (IAM) → Add role assignment** → *Storage Blob Data Contributor* → Managed identity → the Access Connector.
   - **External location**: *External locations → Create* → name `ecom_dev_landing`, URL `abfss://ecom@ecomadls27.dfs.core.windows.net/retail_sales/landing`, and the credential above.

❌ 403 / permission denied: the IAM role is missing, or was added less than about 5 minutes ago.

### Step 3: Give the GitHub robot permissions
Jobs deployed by GitHub run as the service principal. In the **SQL Editor** (with a running SQL warehouse), using the ID from `DEV_AZURE_CLIENT_ID`:
```sql
GRANT USE CATALOG, CREATE SCHEMA ON CATALOG ecom_dev TO `<sp-application-id>`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON CATALOG ecom_dev TO `<sp-application-id>`;
GRANT READ FILES, BROWSE ON EXTERNAL LOCATION ecom_dev_landing TO `<sp-application-id>`;
SHOW GRANTS ON CATALOG ecom_dev;
```
❌ "Catalog does not exist": `CREATE CATALOG ecom_dev;` first. "MANAGE" errors: run it as a metastore admin or the catalog owner.

### Step 4: Run the setup job once
**Jobs & Pipelines → `ecom-setup-schemas` → Run now.** All 5 tasks should turn green. Then:
```sql
SELECT table_schema, table_name
FROM ecom_dev.information_schema.tables
WHERE table_schema IN ('ops', 'silver', 'gold')
ORDER BY 1, 2;
```
✅ 9 tables: gold `daily_sales`, `product_daily_kpis`, `store_daily_kpis`; ops `dq_results`, `feed_config`, `file_audit`, `pipeline_watermark`; silver `retail_sales`, `retail_sales_quarantine`. Also, `SELECT * FROM ecom_dev.ops.feed_config` returns one active `retail_sales` row.

❌ `PERMISSION_DENIED … CREATE`: a grant from step 3 is missing.

### Step 5 (optional): Run setup automatically after every deploy
GitHub → **Settings → Secrets and variables → Actions → Variables → New repository variable** → name `RUN_SETUP_AFTER_DEPLOY`, value `true`. Setup is safe to re-run.

### Step 6: Upload the first sample file
The pipeline reads **external location URL / source system / feed name / delivery_date=… / revision=… / sales_day_*.csv**. For DEV, the full storage path is:

```
container ecom
└─ retail_sales/landing/            ← ecom_dev_landing points here
   └─ ecommerce/                    ← source system
      └─ retail_sales/              ← feed name
         └─ delivery_date=2026-12-01/
            └─ revision=01/
               └─ sales_day_20261130.csv
```
1. Download `sample_data/landing/ecommerce/retail_sales/delivery_date=2026-12-01/revision=01/sales_day_20261130.csv` from GitHub (the **Download raw file** button).
2. Azure portal → `ecomadls27` → **Storage browser → Blob containers → ecom → retail_sales → landing**. Create each folder above with **Add directory**, typing the names exactly (with `=` and no spaces), then **Upload** the file.

Keep the file name. Only names matching `sales_day_*.csv` are picked up.

### Step 7: Run the pipeline for the first time
The sample file has 6 rows, and 2 of them are broken on purpose (33%), so raise the safety limit for this test:
1. Open `ecom-retail-sales-pipeline` → **▾ next to Run now → Run now with different parameters** → set `max_reject_pct` to `50` → **Run**.
2. Watch `bronze_ingest → silver_retail_sales → gold_retail_sales_kpis` turn green. Click a box to see what its notebook printed.

```sql
SELECT revision, status, rows_read, rows_written FROM ecom_dev.ops.file_audit;        -- 01 SUCCEEDED 6 6
SELECT transaction_id, line_number, quantity FROM ecom_dev.silver.retail_sales;      -- 4 rows
SELECT transaction_id, _dq_failures FROM ecom_dev.silver.retail_sales_quarantine;    -- T1004, T1005
SELECT sale_date, transactions, units_sold, net_sales FROM ecom_dev.gold.daily_sales; -- 2026-11-30 3 7 219.95
```
❌ Silver: "above max_reject_pct": you used the default 5. Re-run with 50.
❌ All green but `file_audit` is empty, and Bronze printed `'found': 0`: the file isn't in the folder from step 6. Bronze also prints `Landing base: …`, which is where it looked. Compare that with the Storage browser path and add any missing folders (`ecommerce/retail_sales/`).

### Step 8: Add a correction and the next day
Upload the other two samples the same way:
- `delivery_date=2026-12-01/revision=02/sales_day_20261130.csv`: corrects T1004 and changes T1002's quantity to 4
- `delivery_date=2026-12-02/revision=01/sales_day_20261201.csv`: the next day's sales, with 1 bad row

Run again with `max_reject_pct = 50`.
```sql
SELECT delivery_date, revision, status, rows_written FROM ecom_dev.ops.file_audit ORDER BY 1, 2;
-- 3 rows SUCCEEDED (6, 5, 4); the first file is not loaded twice
SELECT transaction_id, quantity, _revision FROM ecom_dev.silver.retail_sales
WHERE transaction_id IN ('T1002', 'T1004');   -- 4 and 2, both revision 2
SELECT sale_date, transactions, net_sales FROM ecom_dev.gold.daily_sales ORDER BY 1;
-- 2026-11-30 4 250.94 | 2026-12-01 2 152.99
```
A third run with no new files is green and does nothing: Bronze `'new': 0`, Silver "No new Bronze rows", Gold "up to date".

---

## Part B: ADF orchestration (DEV)

### Step 9: Let ADF into Databricks
1. **Find ADF's ID**: Azure portal → **Microsoft Entra ID → Enterprise applications** → filter *Application type = Managed Identities* → your data factory → copy the **Application ID**. If it isn't listed: Data factory → **Settings → Managed identities → System assigned: On**.
2. **Add it to Databricks**: profile icon → **Settings → Identity and access → Service principals → Manage → Add service principal → Add new** → *Microsoft Entra ID managed* → paste the ID, name it `adf-ecom-dev`, and tick **Workspace access**.
3. **Allow it to start the job**: this is done in code, not in the UI, because the job is bundle-managed. `config/dev/environment.yml` sets `adf_service_principal_id`, and the dev target grants it **CAN_MANAGE_RUN** on the pipeline job. After a deploy, the deploy log shows `Created jobs.retail_sales_pipeline_job.permissions`. Note that **⋮ → View as code** only shows job settings, never permissions.

The service principal must exist in the workspace (point 2) *before* the deploy that grants it, or the deploy fails.

### Step 10: Create the linked service
ADF Studio → **Manage** (toolbox) → **Linked services → + New → Compute → Azure Databricks**:
- Name `ls_databricks_dev`
- *From Azure subscription* → your workspace
- Authentication: **System Assigned Managed Identity**
- Cluster: if one is required, **New job cluster** with the smallest node and 1 worker. It isn't used, because the job brings its own serverless compute.

Click **Test connection → Create → Publish all**.
❌ 401: step 9.2 isn't done yet, or wait 2 minutes and retry.

### Step 11: Build the ADF pipeline
1. **Author** (pencil) → **+ → Pipeline** → name `pl_retail_sales_daily`.
2. Activities → **Databricks → Job**, dragged onto the canvas:
   - **General**: name `run_retail_sales_pipeline`, Retry `0`
   - **Azure Databricks**: `ls_databricks_dev`
   - **Settings**: Job `[dev …] ecom-retail-sales-pipeline`, with job parameters left empty
3. **Validate → Debug** and wait for *Succeeded* in **Output**. Then **Publish all**.

✅ The Databricks job's **Runs** list shows a new run launched by ADF.

### Step 12: Schedule it
Pipeline → **Add trigger → New/Edit → + New** → name `tr_retail_sales_daily`, type **Schedule**, every **1 day** at **06:00**, in your time zone → OK → **Publish all**. Keep the Databricks job's own schedule paused, so it doesn't run twice.

Alternative: a **Storage events** trigger on container `ecom`, with *blob path begins with* `retail_sales/landing/ecommerce/retail_sales/`, *ends with* `.csv`, and *Blob created*. That needs the `Microsoft.EventGrid` resource provider registered on the subscription. A byte-identical copy of an already-loaded file is logged as **SKIPPED**.

✅ **Monitor → Trigger runs / Pipeline runs** are green, and new files appear in `ops.file_audit` after each run.

**DEV is now complete end to end:** files land in ADLS, ADF starts the job
daily, and Databricks loads Bronze, then Silver (with data quality), then Gold.

---

## Part C (optional, later): TEST and PROD

The repo is ready (`config/test`, `config/prod`, `deploy-test.yml`, `deploy-prod.yml`). When you want them:

13. **Storage and catalogs**: create containers `ecom-test` and `ecom-prod`. Then, in the SQL Editor (one block per environment):
    ```sql
    CREATE EXTERNAL LOCATION IF NOT EXISTS ecom_test_landing
      URL 'abfss://ecom-test@ecomadls27.dfs.core.windows.net/retail_sales/landing'
      WITH (STORAGE CREDENTIAL `<credential>`);
    CREATE EXTERNAL LOCATION IF NOT EXISTS ecom_test_managed
      URL 'abfss://ecom-test@ecomadls27.dfs.core.windows.net/managed'
      WITH (STORAGE CREDENTIAL `<credential>`);
    CREATE CATALOG IF NOT EXISTS ecom_test
      MANAGED LOCATION 'abfss://ecom-test@ecomadls27.dfs.core.windows.net/managed';
    ```
    Add the same grants as in step 3, on `ecom_test` and `ecom_test_landing`.
14. **Federated credentials**: Entra ID → App registrations → the GitHub app → **Certificates & secrets → Federated credentials → Add** → *GitHub Actions deploying Azure resources*, org `srikanthsmiles1997-maker`, repo `enterprise-ade-elt`, entity **Environment**, name `test`. Repeat for `prod`.
15. **GitHub environments**: **Settings → Environments** → create `test` and `prod`, each with variables `DATABRICKS_HOST`, `AZURE_CLIENT_ID` and `AZURE_TENANT_ID` (plus `RUN_SETUP_AFTER_DEPLOY=true` if wanted). On `prod`, add yourself as a required reviewer and limit deployment branches to `main`.
16. **Switch the deploys on**: add repository variables `TEST_DEPLOY_ENABLED=true` and `PROD_DEPLOY_ENABLED=true`. Until then, those workflows are skipped.
17. **Promote**: merge a PR from develop into main, and `Deploy Databricks Bundle to TEST` runs. For PROD, go to **Actions → Deploy Databricks Bundle to PROD → Run workflow** on `main` and approve it. Then repeat steps 4–12 for that environment. For ADF in TEST or PROD, also set `adf_service_principal_id` in that target's config, the same way as for dev.

---

## When something fails

| Symptom | Where to look |
|---|---|
| Bronze task failed | `SELECT * FROM ecom_dev.ops.file_audit WHERE status = 'FAILED'` → `error_message` |
| Run is green but nothing loaded | Bronze output: `Landing base` and `'found'`. Is the file under `…/ecommerce/retail_sales/delivery_date=…/revision=…/`? |
| Silver: "above max_reject_pct" | `ecom_dev.ops.dq_results` for the run, and rows in `silver.retail_sales_quarantine` |
| Gold: "does not reconcile" | `ops.dq_results` rule `daily_net_sales_reconciles` |
| "Missing tables … run ecom-setup-schemas" | Run step 4 |
| Can't change job settings or permissions in the UI | The job is bundle-managed: change `resources/*.job.yml` or `config/dev/environment.yml` and open a PR |
| Need to reprocess everything | Run the pipeline with `full_refresh = true` |
