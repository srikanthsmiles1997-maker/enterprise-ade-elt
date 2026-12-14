"""End-to-end run of the setup and pipeline notebooks on local Spark + Delta.

The notebooks run unchanged except for two local stand-ins:
- a fake ``dbutils`` (widgets, fs.ls on the local disk, notebook.exit), and
- the session catalog ``spark_catalog`` instead of ``ecom_<env>``, because
  local Spark has no Unity Catalog. The catalog-name check is skipped.
"""

import json
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("delta")

ROOT = Path(__file__).resolve().parents[2]
SAMPLES = ROOT / "sample_data" / "landing" / "ecommerce" / "retail_sales"
CATALOG = "spark_catalog"


class NotebookExit(Exception):
    pass


class Widgets:
    def __init__(self, values):
        self.values = values

    def text(self, name, default, *_):
        self.values.setdefault(name, default)

    def dropdown(self, name, default, *_):
        self.values.setdefault(name, default)

    def get(self, name):
        return self.values[name]


class LocalFS:
    def ls(self, path):
        folder = Path(path.replace("file:", ""))
        if not folder.exists():
            raise FileNotFoundError(f"java.io.FileNotFoundException: {path}")
        return [
            SimpleNamespace(
                path="file:" + str(c) + ("/" if c.is_dir() else ""),
                name=c.name + ("/" if c.is_dir() else ""),
                size=0 if c.is_dir() else c.stat().st_size,
                modificationTime=0,
            )
            for c in sorted(folder.iterdir())
        ]


def run_notebook(spark, notebook, params):
    def exit_(message):
        raise NotebookExit(message)

    dbutils = SimpleNamespace(
        widgets=Widgets(dict(params)), fs=LocalFS(), notebook=SimpleNamespace(exit=exit_)
    )
    scope = {"spark": spark, "dbutils": dbutils, "display": lambda df: None}
    for cell in json.loads((ROOT / notebook).read_text())["cells"]:
        if cell["cell_type"] != "code":
            continue
        code = "".join(cell["source"]).replace('catalog_name != f"ecom_{environment}"', "False")
        try:
            exec(compile(code, notebook, "exec"), scope)
        except NotebookExit as done:
            return str(done)
    return None


@pytest.fixture(scope="module")
def env(spark, tmp_path_factory):
    for schema in ("bronze", "silver", "gold", "ops"):
        spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        spark.sql(f"CREATE SCHEMA {schema}")

    # ops.feed_config DDL as in 01_setup_feed_config (which needs Unity Catalog).
    spark.sql("""
        CREATE TABLE ops.feed_config (
          feed_id STRING, source_system STRING, source_format STRING,
          source_path_pattern STRING, read_options MAP<STRING,STRING>,
          schema_version INT, ingestion_mode STRING, target_schema STRING,
          target_table STRING, is_active BOOLEAN, created_at TIMESTAMP,
          updated_at TIMESTAMP) USING DELTA""")
    feed = json.loads((ROOT / "metadata/feeds/retail_sales.json").read_text())
    options = ", ".join(f"'{k}', '{v}'" for k, v in feed["read_options"].items())
    spark.sql(f"""
        INSERT INTO ops.feed_config VALUES (
          '{feed['feed_id']}', '{feed['source_system']}', '{feed['source_format']}',
          '{feed['source_path_pattern']}', map({options}), {feed['schema_version']},
          '{feed['ingestion_mode']}', '{feed['target_schema']}', '{feed['target_table']}',
          {str(feed['is_active']).lower()}, current_timestamp(), current_timestamp())""")

    base = {"environment": "dev", "catalog_name": CATALOG, "src_path": str(ROOT / "src")}
    run_notebook(spark, "notebooks/setup/03_setup_file_audit.ipynb", base)
    run_notebook(spark, "notebooks/setup/04_setup_pipeline_tables.ipynb", base)

    landing = tmp_path_factory.mktemp("landing")
    feed_dir = landing / feed["source_system"] / feed["feed_id"]
    params = dict(
        base, landing_external_location="", landing_root=f"file:{landing}",
        feed_id="retail_sales", max_reject_pct="5", full_refresh="false",
    )
    return SimpleNamespace(feed_dir=feed_dir, params=params)


def deliver(env, relative, as_revision=None):
    target = env.feed_dir / relative
    if as_revision:
        target = env.feed_dir / relative.replace("revision=02", f"revision={as_revision}")
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(SAMPLES / relative, target)


def run_pipeline(spark, env, run_id, **overrides):
    params = dict(env.params, run_id=run_id, **overrides)
    return [
        run_notebook(spark, "notebooks/bronze/01_ingest_landing_files.ipynb", params),
        run_notebook(spark, "notebooks/silver/01_retail_sales_silver.ipynb", params),
        run_notebook(spark, "notebooks/gold/01_retail_sales_kpis.ipynb", params),
    ]


def rows(spark, sql):
    return [tuple(r) for r in spark.sql(sql).collect()]


def test_end_to_end(spark, env):
    # Run 1: 2 of 6 rows fail DQ (33%) -> Silver stops before changing anything.
    deliver(env, "delivery_date=2026-12-01/revision=01/sales_day_20261130.csv")
    with pytest.raises(RuntimeError, match="above max_reject_pct"):
        run_pipeline(spark, env, "run1")
    assert rows(spark, "SELECT count(*) FROM silver.retail_sales") == [(0,)]
    assert rows(spark, "SELECT count(*) FROM ops.pipeline_watermark") == [(0,)]

    # Run 2: retry with a looser threshold; Bronze has nothing new, quarantine is not duplicated.
    run_pipeline(spark, env, "run2", max_reject_pct="50")
    assert rows(spark, "SELECT count(*) FROM bronze.retail_sales") == [(6,)]
    assert rows(spark, "SELECT transaction_id, _run_id FROM silver.retail_sales_quarantine ORDER BY 1") == [
        ("T1004", "run2"), ("T1005", "run2")]
    assert rows(spark, "SELECT count(*) FROM silver.retail_sales") == [(4,)]

    # Run 3: corrected revision 02, next day's file, and a byte-identical revision 03.
    deliver(env, "delivery_date=2026-12-01/revision=02/sales_day_20261130.csv")
    deliver(env, "delivery_date=2026-12-02/revision=01/sales_day_20261201.csv")
    deliver(env, "delivery_date=2026-12-01/revision=02/sales_day_20261130.csv", as_revision="03")
    run_pipeline(spark, env, "run3", max_reject_pct="50")

    assert rows(spark, """
        SELECT revision, status, rows_read, rows_written FROM ops.file_audit
        ORDER BY delivery_date, revision""") == [
        ("01", "SUCCEEDED", 6, 6),
        ("02", "SUCCEEDED", 5, 5),
        ("03", "SKIPPED", None, None),
        ("01", "SUCCEEDED", 4, 4),
    ]
    silver = {
        (r[0], r[1]): r[2:]
        for r in rows(spark, """
            SELECT transaction_id, line_number, quantity, _revision FROM silver.retail_sales""")
    }
    assert len(silver) == 8
    assert silver[("T1002", 1)] == (4, 2)  # latest revision wins
    assert silver[("T1004", 1)] == (2, 2)  # fixed in revision 02

    daily = rows(spark, "SELECT CAST(sale_date AS STRING), CAST(net_sales AS STRING), transactions "
                        "FROM gold.daily_sales ORDER BY 1")
    assert daily == [("2026-11-30", "250.94", 4), ("2026-12-01", "152.99", 2)]
    assert rows(spark, """
        SELECT product_id FROM gold.product_daily_kpis
        WHERE sale_date = DATE'2026-11-30' AND net_sales_rank = 1""") == [("P300",)]
    assert rows(spark, """
        SELECT CAST(avg_basket_value AS STRING) FROM gold.store_daily_kpis
        WHERE sale_date = DATE'2026-11-30' AND store_id = 'S01'""") == [("82.49",)]
    assert rows(spark, """
        SELECT max(failed_rows) FROM ops.dq_results WHERE layer = 'gold'""") == [(0,)]

    # Run 4: nothing new anywhere.
    bronze_exit, silver_exit, gold_exit = run_pipeline(spark, env, "run4", max_reject_pct="50")
    assert bronze_exit is None
    assert silver_exit.startswith("No new Bronze rows")
    assert gold_exit.startswith("Gold is up to date")
    assert rows(spark, "SELECT count(*) FROM bronze.retail_sales") == [(15,)]
