# Project overview: enterprise-ade-elt

An end-to-end, metadata-driven **e-commerce ELT pipeline** on Azure. Retail
sales files land in Azure Data Lake Storage (ADLS). Azure Data Factory (ADF)
starts a Databricks job every day. Databricks loads the data through a
**Bronze → Silver → Gold** medallion design into Unity Catalog tables that
are ready for reporting. All code is versioned in GitHub, tested in CI and
deployed with Databricks Asset Bundles.

**Status (December 2026):** DEV is live end to end. TEST and PROD are
defined in code (bundle targets and deploy workflows) but not set up in
Azure yet.

---

## 1. The flow at a glance

```
 Source system
      │  CSV files: sales_day_*.csv
      ▼
┌──────────────────────────────────────────────────────────────┐
│ ADLS Gen2  (storage account ecomadls27, container ecom)       │
│ retail_sales/landing/ecommerce/retail_sales/                  │
│   delivery_date=YYYY-MM-DD/revision=NN/sales_day_*.csv        │
└──────────────────────────────────────────────────────────────┘
      │  daily 06:00 trigger
      ▼
┌──────────────────────────────┐
│ Azure Data Factory           │  pl_retail_sales_daily
│ Databricks Job activity      │  → runs the Databricks job
└──────────────────────────────┘
      ▼
┌──────────────────────────────────────────────────────────────┐
│ Databricks job: ecom-retail-sales-pipeline (serverless)       │
│                                                              │
│  bronze_ingest ──► silver_retail_sales ──► gold_retail_sales_kpis
│       │                   │                       │           │
│  bronze.retail_sales  silver.retail_sales   gold.daily_sales  │
│  ops.file_audit       silver.…_quarantine   gold.product_daily_kpis
│                       ops.dq_results        gold.store_daily_kpis
│                       ops.pipeline_watermark                  │
└──────────────────────────────────────────────────────────────┘
      ▼
 Reporting (Databricks SQL, Power BI, …) on the ecom_dev.gold tables
```

---

## 2. What happens end to end, stage by stage

### Stage 0: Configuration (metadata-driven)
- Each source feed is described by a JSON file in `metadata/feeds/`
  (`retail_sales.json`: source system, file format, CSV options, path
  pattern, target table, active flag).
- The setup job syncs these files into the table **`ops.feed_config`** with
  an idempotent MERGE. To add a feed you add a JSON file, not code.

### Stage 1: Landing
- Source files are dropped into ADLS under
  `…/ecommerce/retail_sales/delivery_date=YYYY-MM-DD/revision=NN/`.
- `delivery_date` says which day the file was delivered. `revision` lets
  the source re-send a corrected file for the same day (01, 02, …).
- Unity Catalog's **external location** `ecom_dev_landing` gives Databricks
  governed read access to this folder.

### Stage 2: Orchestration
- **ADF** pipeline `pl_retail_sales_daily` runs on a daily 06:00 schedule
  trigger and calls the Databricks job through the **Databricks Job
  activity**, using ADF's managed identity (no secrets).
- The Databricks job runs three tasks in order and stops at the first
  failure. Each task retries once.

### Stage 3: Bronze, raw and audited
Notebook: `notebooks/bronze/01_ingest_landing_files.ipynb`
- Reads every active Bronze feed from `ops.feed_config`.
- Lists only the folders that match the feed's path pattern and skips any
  file already loaded (by path) or with identical content (SHA-256 hash).
- Logs every file in **`ops.file_audit`**: STARTED → SUCCEEDED, FAILED or
  SKIPPED, with rows read and written, and the error message on failure.
- Writes the file **as is** (all values as text) to `bronze.retail_sales`,
  plus lineage columns: source file, delivery date, revision, run ID and
  ingest time.
- Safe to retry: a re-run replaces the rows for the retried files instead
  of duplicating them.

### Stage 4: Silver, clean, valid and de-duplicated
Notebook: `notebooks/silver/01_retail_sales_silver.ipynb`
- Reads only Bronze rows newer than its watermark in
  **`ops.pipeline_watermark`** (incremental).
- Cleans the data: trims text, turns blanks into NULL, upper-cases IDs and
  currency, and converts types safely with `try_cast` (decimals, integers,
  timestamps). It also derives `sale_date`, `gross_amount` and `net_amount`.
- Runs **11 data quality rules**: missing keys, invalid quantity, price,
  discount, currency or timestamp, sale after delivery, and missing lineage.
  - Failing rows go to **`silver.retail_sales_quarantine`**, with the names
    of the rules they broke.
  - Counts per rule go to **`ops.dq_results`**.
  - If more than `max_reject_pct` (default 5%) of rows fail, the job stops
    *before* Silver changes.
- **Latest revision wins** per business key (`transaction_id`,
  `line_number`). A MERGE never lets an older revision overwrite a newer one.
- The Delta **change data feed** is switched on so Gold can see exactly what
  changed.

### Stage 5: Gold, business KPIs
Notebook: `notebooks/gold/01_retail_sales_kpis.ipynb`

| Table | One row per | KPIs |
|---|---|---|
| `gold.daily_sales` | day, currency | transactions, line items, units, gross, discounts, net sales, average transaction value, customers, active stores and products |
| `gold.product_daily_kpis` | day, product, currency | units, sales, average selling price, stores selling, daily rank by net sales |
| `gold.store_daily_kpis` | day, store, currency | transactions, units, sales, average basket value, units per transaction, discount rate, product mix, customers |

- Rebuilds only the dates that changed, read from the Silver change data feed.
- Checks that Gold net sales match Silver, and records the result in
  `ops.dq_results`. The task fails if they don't match.

### Stage 6: Operations and monitoring

| Table | Answers the question |
|---|---|
| `ops.feed_config` | Which feeds exist and how are they read? |
| `ops.file_audit` | Which files arrived, when, and did they load? |
| `ops.dq_results` | How many rows failed each quality rule, per run? |
| `ops.pipeline_watermark` | How far has each layer processed? |
| `silver.retail_sales_quarantine` | Which exact rows were rejected, and why? |

Job runs and failures are visible in Databricks *Jobs & Pipelines* and in
ADF *Monitor*.

---

## 3. Technology and what it is used for

| Technology | Used for |
|---|---|
| **Azure Data Lake Storage Gen2** | Landing zone for source files and storage for the Delta tables |
| **Azure Data Factory** | Scheduling and orchestration: daily trigger that starts the Databricks job |
| **Azure Databricks (serverless)** | Runs the Bronze, Silver and Gold notebooks with PySpark and SQL |
| **Delta Lake** | Table format: ACID MERGE, `replaceWhere` overwrites, change data feed, time travel |
| **Unity Catalog** | Governance: catalogs (`ecom_dev`), schemas (`bronze`, `silver`, `gold`, `ops`), external locations, permissions (GRANTs) |
| **PySpark / Spark SQL** | All transformations, data quality rules and KPI calculations |
| **Databricks Asset Bundles** (`databricks.yml`, `resources/`, `config/`) | Infrastructure as code for jobs, parameters, schedules and permissions per environment |
| **GitHub** | Source control. Branch flow: feature branch → PR → `develop` → (later) `main` |
| **GitHub Actions** | CI (structure check, config validator, unit and integration tests) and CD (bundle deploy) |
| **Microsoft Entra ID + OIDC** | Passwordless sign-in: GitHub deploys as service principal `app-ecom-github` through federated credentials, and ADF uses its managed identity |
| **pytest + local PySpark + Delta** | Unit tests for the shared logic, and an end-to-end test that runs every notebook locally |
| **Python** (`src/common/`) | Shared, tested logic used by the notebooks: file discovery, cleaning, data quality, KPIs, table definitions |

---

## 4. Repository map

| Path | What's inside |
|---|---|
| `metadata/feeds/` | Feed definitions (JSON) → `ops.feed_config` |
| `notebooks/setup/` | 00 schemas, 01 feed config table, 02 feed config sync, 03 file audit table, 04 pipeline tables |
| `notebooks/bronze/`, `silver/`, `gold/` | The three pipeline stages |
| `src/common/` | `landing.py` (file discovery), `retail_sales.py` (Silver and Gold logic), `tables.py` (table DDL) |
| `resources/` | Bundle job definitions: `ecom-setup-schemas`, `ecom-retail-sales-pipeline` |
| `config/dev\|test\|prod/` | Bundle target per environment (catalog, external locations, ADF permission) |
| `.github/workflows/` | CI (`ci.yml`, `validate-config.yml`) and deploys (`deploy-dev.yml`, `deploy-test.yml`, `deploy-prod.yml`, `deploy-bundle.yml`) |
| `tests/` | `validate_config.py`, `unit/`, `integration/` |
| `sample_data/` | Example landing files showing the folder layout and revisions |
| `docs/` | This overview, the pipeline design and the hands-on setup guide |

---

## 5. How a change gets to Databricks

1. Create a branch and change notebooks, `src/` or YAML.
2. Open a PR to `develop`. CI runs the structure check, the config validator, the unit tests and the end-to-end test.
3. Merge. `deploy-dev.yml` signs in to Azure with OIDC, then validates, plans and deploys the bundle to DEV. If `RUN_SETUP_AFTER_DEPLOY=true`, it also runs the setup job.
4. ADF picks up the new code at the next run. Nothing to change in ADF.

---

## 6. Environments

| | DEV | TEST | PROD |
|---|---|---|---|
| Catalog | `ecom_dev` | `ecom_test` | `ecom_prod` |
| Deployed by | push to `develop` | push to `main` | manual run, with approval |
| Status | **Live**, ADF daily trigger | Defined in code, not set up | Defined in code, not set up |

The steps to set up TEST and PROD are in Part C of the
[hands-on setup guide](hands_on_setup_guide.md).

## Related docs
- [Pipeline design and rules](retail_sales_pipeline.md)
- [Hands-on setup guide: Databricks and ADF](hands_on_setup_guide.md)
