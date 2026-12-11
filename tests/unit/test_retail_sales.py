from datetime import date
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from common import retail_sales as rs  # noqa: E402


@pytest.fixture(scope="module")
def bronze(spark, sample_landing):
    """Read the sample landing files the way the Bronze notebook does."""
    raw = spark.read.option("header", "true").csv(
        str(sample_landing / "delivery_date=*" / "revision=*" / "sales_day_*.csv")
    )
    path = F.col("_metadata.file_path")
    return raw.select(
        "*",
        path.alias("_source_file_path"),
        F.to_date(F.regexp_extract(path, r"delivery_date=([0-9-]+)", 1)).alias("_delivery_date"),
        F.regexp_extract(path, r"revision=([0-9]+)", 1).alias("_revision"),
        F.current_timestamp().alias("_ingested_at"),
    )


@pytest.fixture(scope="module")
def checked(bronze):
    return rs.apply_dq_rules(rs.standardize(bronze)).cache()


def test_dq_rules_flag_bad_rows(checked):
    failures = {
        (r.transaction_id, r._revision): sorted(r._dq_failures)
        for r in checked.where(F.size("_dq_failures") > 0).collect()
    }
    assert failures == {
        ("T1004", 1): ["invalid_quantity"],
        ("T1005", 1): ["invalid_transaction_ts"],
        ("T2003", 1): ["invalid_discount"],
    }


def test_dq_summary_counts(checked):
    summary = {r.rule_name: (r.failed_rows, r.total_rows) for r in rs.dq_summary(checked).collect()}
    assert set(summary) == set(rs.DQ_RULES)
    assert summary["invalid_discount"] == (1, 15)
    assert summary["missing_store_id"] == (0, 15)


def test_typing_and_defaults(checked):
    row = checked.where("transaction_id = 'T1003' AND _revision = 2").first()
    assert row.discount_amount == Decimal("0.00")
    assert row.net_amount == Decimal("120.00")
    assert row.customer_id is None
    assert checked.where("transaction_id = 'T2002'").first().currency == "USD"


def test_latest_revision_wins(checked):
    valid, rejected = rs.split_valid(checked)
    latest = {
        (r.transaction_id, r.line_number): r
        for r in rs.latest_revision(valid).collect()
    }
    assert len(latest) == 8
    assert latest[("T1002", 1)].quantity == 4
    assert latest[("T1002", 1)]._revision == 2
    # Corrected in revision 02 after failing DQ in revision 01.
    assert latest[("T1004", 1)].quantity == 2
    assert rejected.count() == 3
    assert valid.columns == rs.SILVER_COLUMNS


def test_missing_column_fails_dq(spark):
    df = spark.createDataFrame(
        [("T9", "1", "2026-12-01 10:00:00", "S1", "P1", "1", "1.00", "USD",
          date(2026, 12, 2), "01", "/p", None)],
        "`Transaction ID` string, line_number string, transaction_ts string, store_id string,"
        " product_id string, quantity string, unit_price string, currency string,"
        " _delivery_date date, _revision string, _source_file_path string, _ingested_at timestamp",
    )
    row = rs.apply_dq_rules(rs.standardize(df)).first()
    assert row.transaction_id == "T9"  # header "Transaction ID" was normalised
    assert row._dq_failures == []
    assert row.discount_amount == Decimal("0.00")


def test_gold_kpis(checked):
    valid, _ = rs.split_valid(checked)
    silver = rs.latest_revision(valid)

    daily = {r.sale_date: r for r in rs.daily_sales(silver).collect()}
    nov30 = daily[date(2026, 11, 30)]
    # T1001 (39.98 + 5.00) + T1002 (79.96 - 5.00) + T1003 120.00 + T1004 11.00
    assert nov30.net_sales == Decimal("250.94")
    assert nov30.transactions == 4
    assert nov30.units_sold == 10
    assert nov30.distinct_customers == 3
    assert daily[date(2026, 12, 1)].net_sales == Decimal("152.99")

    products = {
        (r.sale_date, r.product_id): r for r in rs.product_daily_kpis(silver).collect()
    }
    top = products[(date(2026, 11, 30), "P300")]
    assert top.net_sales_rank == 1
    assert products[(date(2026, 11, 30), "P100")].units_sold == 6

    stores = {(r.sale_date, r.store_id): r for r in rs.store_daily_kpis(silver).collect()}
    s01 = stores[(date(2026, 11, 30), "S01")]
    assert s01.transactions == 2
    assert s01.net_sales == Decimal("164.98")
    assert s01.avg_basket_value == Decimal("82.49")
    assert s01.discount_rate == Decimal("0.0030")


def test_sanitize_column_name():
    assert rs.sanitize_column_name("﻿Unit Price ($)") == "unit_price"
    assert rs.sanitize_column_name("  ") == "unnamed"


def test_spark_path_normalization_matches_python(spark):
    from common.landing import normalize_path, spark_normalized_path

    paths = [
        "dbfs:/Volumes/c/s/v/delivery_date%3D2026-12-01/revision%3D01/a%20b.csv",
        "abfss://landing@acct.dfs.core.windows.net/x/delivery_date=2026-12-01/a.csv",
        "/Volumes/c/s/v/dir/",
    ]
    df = spark.createDataFrame([(p,) for p in paths], "p string")
    got = [r[0] for r in df.select(F.expr(spark_normalized_path("p"))).collect()]
    assert got == [normalize_path(p) for p in paths]
