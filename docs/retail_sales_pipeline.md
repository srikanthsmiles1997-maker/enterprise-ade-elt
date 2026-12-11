# retail_sales medallion pipeline

Job: `ecom-retail-sales-pipeline` (`resources/retail_sales_pipeline.job.yml`),
three tasks that run in order: `bronze_ingest` → `silver_retail_sales` →
`gold_retail_sales_kpis`. Run `ecom-setup-schemas` first; it creates every
table the pipeline uses.

## Landing layout

```
<landing base>/<source_system>/<feed_id>/delivery_date=YYYY-MM-DD/revision=NN/sales_day_*.csv
```

The landing base is the URL of the `landing_external_location` bundle
variable (`ecom_dev_landing` in DEV). Set the job parameter `landing_root` to
use another base, such as `/Volumes/ecom_dev/ops/landing`.
`sample_data/landing/ecommerce/retail_sales` holds example files in this
layout: copy that folder to `<landing base>/ecommerce/retail_sales` to try the
pipeline.

## Source file (assumed contract)

| column | type in Silver | notes |
|---|---|---|
| transaction_id | STRING | business key, part 1 |
| line_number | INT | business key, part 2, must be > 0 |
| transaction_ts | TIMESTAMP | `sale_date` is derived from it |
| store_id, product_id | STRING | upper-cased |
| customer_id | STRING | optional |
| quantity | INT | must be > 0 |
| unit_price | DECIMAL(18,2) | must be >= 0 |
| discount_amount | DECIMAL(18,2) | blank = 0, between 0 and quantity × unit_price |
| currency | STRING | 3-letter code, upper-cased |
| payment_method | STRING | lower-cased |

The column list lives in `src/common/retail_sales.py` (`SOURCE_COLUMNS`).

## Bronze (`notebooks/bronze/01_ingest_landing_files.ipynb`)

- Driven by `ops.feed_config`: every active feed with `target_schema = bronze`,
  or only the `feed_id` parameter when set. Uses each feed's `source_format`,
  `read_options` and `source_path_pattern`.
- Lists only folders that can match the pattern, then skips any path already
  `SUCCEEDED` or `SKIPPED` in `ops.file_audit`.
- A new path whose SHA-256 matches an ingested file is recorded as `SKIPPED`.
- Each new file gets a `STARTED` audit row, then `SUCCEEDED` with
  `rows_read`/`rows_written`, or `FAILED` with the error. A row-count mismatch
  fails the file.
- Values stay as text. Lineage columns: `_source_file_path`, `_delivery_date`,
  `_revision`, `_attempt_id`, `_run_id`, `_feed_id`, `_schema_version`,
  `_file_modification_time`, `_ingested_at`. New source columns are added
  (`mergeSchema`).
- Retries are safe: the write replaces Bronze rows for the files being loaded.

## Silver (`notebooks/silver/01_retail_sales_silver.ipynb`)

- Reads Bronze rows newer than its watermark in `ops.pipeline_watermark`.
- Trims text, turns blanks into NULL and types values with `try_cast`.
- Data quality rules (`DQ_RULES`): missing or invalid key, timestamp, store,
  product, quantity, price, discount, currency, lineage, and sale after
  delivery. Per-rule counts go to `ops.dq_results`; failing rows go to
  `silver.retail_sales_quarantine` with the rule names.
- If more than `max_reject_pct` (default 5) percent of rows fail, the task
  fails before Silver changes and the watermark stays put.
- Latest revision wins per (transaction_id, line_number): newest
  `delivery_date`, then highest `revision`. The MERGE never lets an older
  revision overwrite a newer one, and a row that fails DQ never replaces a
  good row.
- `full_refresh = true` reprocesses all of Bronze (idempotent).

## Gold (`notebooks/gold/01_retail_sales_kpis.ipynb`)

| table | grain | KPIs |
|---|---|---|
| gold.daily_sales | sale_date, currency | transactions, line items, units, gross, discounts, net, avg transaction value, customers, active stores and products |
| gold.product_daily_kpis | sale_date, product_id, currency | transactions, units, gross, discounts, net, avg selling price, stores selling, net sales rank |
| gold.store_daily_kpis | sale_date, store_id, currency | transactions, units, gross, discounts, net, avg basket value, units per transaction, discount rate, distinct products and customers |

- Reads the Silver change data feed since the last processed Delta version
  and rebuilds only the affected sale dates (including a row's old date when
  a correction moved it). First run, `full_refresh = true`, or an expired
  change feed rebuilds everything.
- Checks that `gold.daily_sales` net sales reconcile with Silver for the
  rebuilt dates and records the result in `ops.dq_results`.

## Tests

```
pip install -r requirements-dev.txt
python -m pytest -q tests/unit        # needs Java 17+
python tests/validate_config.py
```
