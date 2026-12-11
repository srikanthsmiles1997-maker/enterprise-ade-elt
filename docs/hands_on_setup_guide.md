# Hands-on setup guide: Databricks and ADF

Everything in the repo is ready. These are the steps only you can do, in
order. Each step says how to check it worked before you move on.

Names used below (change them if yours differ):
catalogs `ecom_dev` / `ecom_test` / `ecom_prod`, external locations
`ecom_<env>_landing` and `ecom_<env>_managed`, service principal used by
GitHub Actions (its client ID is in `DEV_AZURE_CLIENT_ID`).

---

## Part A: DEV in Databricks

### 1. Merge the PR into develop
The `Deploy Databricks Bundle to DEV` workflow runs on the push.
**Check:** the workflow is green, and in the workspace under
Workflows you see `[dev <you>] ecom-setup-schemas` and
`[dev <you>] ecom-retail-sales-pipeline`.

### 2. Make sure the landing storage exists
In the Azure portal, on the ADLS Gen2 account used for landing, create a
container (for example `landing`). In Databricks, Catalog → External Data,
confirm the external location `ecom_dev_landing` points at it
(`abfss://landing@<account>.dfs.core.windows.net/`) and **Test connection**
passes.

### 3. Grant the service principal what it needs
Run in a SQL editor as an admin (replace `<sp-application-id>`):

```sql
GRANT USE CATALOG, CREATE SCHEMA ON CATALOG ecom_dev TO `<sp-application-id>`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON CATALOG ecom_dev TO `<sp-application-id>`;
GRANT READ FILES, BROWSE ON EXTERNAL LOCATION ecom_dev_landing TO `<sp-application-id>`;
```
Grant yourself the same if you will run jobs as yourself.

### 4. Run the setup job once
Workflows → `ecom-setup-schemas` → Run now.
**Check:** all 5 tasks are green, and this returns 7 tables across ops, silver and gold:

```sql
SHOW TABLES IN ecom_dev.ops;      -- feed_config, file_audit, pipeline_watermark, dq_results
SHOW TABLES IN ecom_dev.silver;   -- retail_sales, retail_sales_quarantine
SHOW TABLES IN ecom_dev.gold;     -- daily_sales, product_daily_kpis, store_daily_kpis
SELECT * FROM ecom_dev.ops.feed_config;  -- 1 row: retail_sales
```

### 5. Turn on setup-after-deploy (optional)
GitHub → Settings → Secrets and variables → Actions → Variables → add
`RUN_SETUP_AFTER_DEPLOY = true`. From then on every deploy also runs the
setup job (it is safe to re-run).

### 6. Upload the sample files
Copy the folder `sample_data/landing/ecommerce/retail_sales/delivery_date=2026-12-01/revision=01`
to `landing/ecommerce/retail_sales/delivery_date=2026-12-01/revision=01/`
in the container (Storage Explorer or `azcopy`). Keep the folder names exactly.

### 7. Run the pipeline the first time
Workflows → `ecom-retail-sales-pipeline` → Run now with different parameters →
set `max_reject_pct` to `50` (the sample file has 2 bad rows out of 6 on
purpose). With the default `5` the Silver task fails on purpose, which is also
worth seeing once.
**Check:**

```sql
SELECT status, revision, rows_read, rows_written FROM ecom_dev.ops.file_audit;  -- 1 SUCCEEDED, 6 rows
SELECT count(*) FROM ecom_dev.silver.retail_sales;                              -- 4
SELECT transaction_id, _dq_failures FROM ecom_dev.silver.retail_sales_quarantine; -- T1004, T1005
SELECT * FROM ecom_dev.gold.daily_sales;
```

### 8. Prove the incremental logic
Upload `delivery_date=2026-12-01/revision=02` and `delivery_date=2026-12-02/revision=01`
the same way, then run the pipeline again (`max_reject_pct` 50).
**Check:**

```sql
SELECT transaction_id, quantity, _revision FROM ecom_dev.silver.retail_sales
WHERE transaction_id IN ('T1002','T1004');          -- quantity 4 and 2, revision 2
SELECT sale_date, net_sales FROM ecom_dev.gold.daily_sales ORDER BY 1;
-- 2026-11-30 250.94, 2026-12-01 152.99
```
Run it a third time with no new files: Bronze finds nothing new, Silver and
Gold exit with "nothing to do". That's the expected result.

---

## Part B: ADF orchestration

### 9. Give ADF access to Databricks
In the workspace, add the ADF managed identity as a workspace user
(Settings → Identity and access → Service principals → Add, using the
ADF's managed identity application ID), and give it **Can Manage Run**
on the `ecom-retail-sales-pipeline` job (job → Permissions).

### 10. Create the linked service
ADF Studio → Manage → Linked services → New → Azure Databricks.
Authentication: Managed service identity. Workspace URL: your DEV host.
Cluster: any option works, because the job already defines its own compute.

### 11. Build the pipeline `pl_retail_sales_daily`
1. (If ADF lands the files) a **Copy data** activity from the source into
   `landing/ecommerce/retail_sales/delivery_date=@{formatDateTime(utcNow(),'yyyy-MM-dd')}/revision=01/`.
2. A **Databricks Job** activity (under Databricks in the activity list) →
   pick the linked service → Job: `ecom-retail-sales-pipeline`.
   Job parameters: leave empty to use the defaults, or set `feed_id`,
   `max_reject_pct`, `full_refresh`.
3. Connect Copy → Job on success.

Commit the ADF JSON into the repo's `adf/` folder (ADF Git integration →
root folder `/adf`) so it is versioned with the rest.

### 12. Trigger it
Add a schedule trigger (daily), or a storage event trigger on
`landing/ecommerce/retail_sales/` blob created. Keep the Databricks job's own
schedule paused in DEV so it doesn't run twice.
**Check:** Monitor → Pipeline runs is green, and a new run shows up in the
Databricks job's run history with the same start time.

---

## Part C: TEST and PROD

### 13. Create the Azure and Databricks pieces per environment
For `test` and `prod`: catalog `ecom_<env>`, external locations
`ecom_<env>_landing` and `ecom_<env>_managed`, and the same grants as step 3.

### 14. Federated credentials for GitHub
On the service principal (Entra ID → App registrations → Certificates & secrets →
Federated credentials) add one per environment:
subject `repo:srikanthsmiles1997-maker/enterprise-ade-elt:environment:test`
and `...:environment:prod`.

### 15. GitHub environments
GitHub → Settings → Environments → create `test` and `prod`. On each, add
variables `DATABRICKS_HOST`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID` (and
`RUN_SETUP_AFTER_DEPLOY=true` if wanted). On `prod`, add yourself as a
required reviewer and restrict deployment branches to `main`.

### 16. Promote
Open a PR develop → main and merge it: `Deploy Databricks Bundle to TEST` runs.
Repeat steps 4–8 against `ecom_test`. Then Actions → `Deploy Databricks Bundle
to PROD` → Run workflow on `main` → approve. In PROD the pipeline job's
schedule is unpaused (06:00 UTC daily); pause it there if ADF is the
scheduler.

---

## When something fails

| Symptom | Where to look |
|---|---|
| Bronze task failed | `SELECT * FROM ecom_<env>.ops.file_audit WHERE status = 'FAILED'` → `error_message` |
| Silver says "above max_reject_pct" | `ops.dq_results` for the run, rows in `silver.retail_sales_quarantine` |
| Gold says "does not reconcile" | `ops.dq_results` rule `daily_net_sales_reconciles` |
| "Missing tables … run ecom-setup-schemas" | run step 4 |
| Need to reprocess everything | run the pipeline with `full_refresh = true` |
