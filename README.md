# enterprise-ade-elt

Metadata-driven e-commerce ELT on Azure Databricks, Unity Catalog and
Databricks Asset Bundles, with a Bronze → Silver → Gold medallion pipeline.

## Jobs

| Job | What it does |
|---|---|
| `ecom-setup-schemas` | Creates `bronze`, `silver`, `gold`, `ops` schemas, `ops.feed_config` (synced from `metadata/feeds`), `ops.file_audit`, and the pipeline tables. Safe to re-run. |
| `ecom-retail-sales-pipeline` | Bronze ingestion → Silver cleaning and data quality → Gold KPIs for the `retail_sales` feed. |

## Environments and deployment

| Target | Catalog | Deploys when | Workflow |
|---|---|---|---|
| dev | `ecom_dev` | push to `develop` | `deploy-dev.yml` |
| test | `ecom_test` | push to `main` | `deploy-test.yml` |
| prod | `ecom_prod` | manual, from `main`, with approval | `deploy-prod.yml` |

Branch flow: `feature/*` → PR to `develop` → PR to `main`. Every PR runs the
config validator plus unit and integration tests (`validate-config.yml`).
Set `RUN_SETUP_AFTER_DEPLOY=true` to run the setup job after each deploy.

## Layout

```
config/<env>/environment.yml   bundle target per environment
metadata/feeds/                feed definitions synced into ops.feed_config
notebooks/setup|bronze|silver|gold
src/common/                    shared logic used by the notebooks (unit tested)
resources/                     bundle job definitions
sample_data/landing/           example landing files
tests/unit, tests/integration  pytest; integration runs every notebook on local Spark + Delta
docs/                          pipeline design and the hands-on setup guide
adf/                           Azure Data Factory assets (ADF Git root)
```

## Run the tests locally

```
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/python tests/validate_config.py
.venv/bin/python -m pytest -q tests      # needs Java 17+
```

## Docs

- [Project overview: what it does end to end and which tech is used for what](docs/project_overview.md)
- [Pipeline design](docs/retail_sales_pipeline.md)
- [Hands-on setup guide: Databricks and ADF](docs/hands_on_setup_guide.md)
