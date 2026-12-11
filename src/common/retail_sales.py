"""Silver and Gold transformations for the retail_sales feed.

Functions take and return Spark DataFrames and hold no I/O, so they can be
unit tested with a local SparkSession and reused by the notebooks.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from common.landing import sanitize_column_name

FEED_ID = "retail_sales"
BUSINESS_KEY = ["transaction_id", "line_number"]

# Source CSV columns, in file order. Bronze keeps them as strings.
SOURCE_COLUMNS = [
    "transaction_id",
    "line_number",
    "transaction_ts",
    "store_id",
    "product_id",
    "customer_id",
    "quantity",
    "unit_price",
    "discount_amount",
    "currency",
    "payment_method",
]

BRONZE_METADATA = [
    "_delivery_date",
    "_revision",
    "_source_file_path",
    "_ingested_at",
]

MONEY = "DECIMAL(18,2)"

# Rule name -> condition that is TRUE when the row FAILS the rule.
# A condition that evaluates to NULL counts as passed, so each rule must test
# for NULL itself where NULL is a failure.
DQ_RULES: dict[str, str] = {
    "missing_transaction_id": "transaction_id IS NULL",
    "invalid_line_number": "line_number IS NULL OR line_number <= 0",
    "invalid_transaction_ts": "transaction_ts IS NULL",
    "missing_store_id": "store_id IS NULL",
    "missing_product_id": "product_id IS NULL",
    "invalid_quantity": "quantity IS NULL OR quantity <= 0",
    "invalid_unit_price": "unit_price IS NULL OR unit_price < 0",
    "invalid_discount": (
        "discount_amount IS NULL OR discount_amount < 0 "
        "OR (gross_amount IS NOT NULL AND discount_amount > gross_amount)"
    ),
    "invalid_currency": "currency IS NULL OR NOT currency RLIKE '^[A-Z]{3}$'",
    "sale_after_delivery": "sale_date > _delivery_date",
    "missing_lineage": "_delivery_date IS NULL OR _revision IS NULL",
}

SILVER_COLUMNS = [
    "transaction_id",
    "line_number",
    "transaction_ts",
    "sale_date",
    "store_id",
    "product_id",
    "customer_id",
    "quantity",
    "unit_price",
    "discount_amount",
    "gross_amount",
    "net_amount",
    "currency",
    "payment_method",
    "_delivery_date",
    "_revision",
    "_source_file_path",
    "_bronze_ingested_at",
]


def _clean_text(column: str) -> Column:
    value = F.trim(F.col(column).cast("string"))
    return F.when(value == "", None).otherwise(value)


def _try_cast(column: str, data_type: str) -> Column:
    return F.expr(f"try_cast(`{column}` AS {data_type})")


def standardize(bronze: DataFrame) -> DataFrame:
    """Clean and type Bronze rows. Returns raw text plus typed columns.

    Raw values are kept with a ``raw_`` prefix so rejected rows can be
    quarantined exactly as received.
    """
    df = bronze.toDF(
        *[c if c.startswith("_") else sanitize_column_name(c) for c in bronze.columns]
    )

    for column in SOURCE_COLUMNS:
        if column not in df.columns:
            df = df.withColumn(column, F.lit(None).cast("string"))

    df = df.select(
        *[_clean_text(c).alias(f"raw_{c}") for c in SOURCE_COLUMNS],
        F.col("_delivery_date").cast("date").alias("_delivery_date"),
        _try_cast("_revision", "INT").alias("_revision"),
        F.col("_source_file_path"),
        F.col("_ingested_at").alias("_bronze_ingested_at"),
    )

    typed = df.select(
        "*",
        F.col("raw_transaction_id").alias("transaction_id"),
        _try_cast("raw_line_number", "INT").alias("line_number"),
        _try_cast("raw_transaction_ts", "TIMESTAMP").alias("transaction_ts"),
        F.upper(F.col("raw_store_id")).alias("store_id"),
        F.upper(F.col("raw_product_id")).alias("product_id"),
        F.col("raw_customer_id").alias("customer_id"),
        _try_cast("raw_quantity", "INT").alias("quantity"),
        _try_cast("raw_unit_price", MONEY).alias("unit_price"),
        # A blank discount means no discount; text that is not a number stays NULL.
        F.when(F.col("raw_discount_amount").isNull(), F.lit(0).cast(MONEY))
        .otherwise(_try_cast("raw_discount_amount", MONEY))
        .alias("discount_amount"),
        F.upper(F.col("raw_currency")).alias("currency"),
        F.lower(F.col("raw_payment_method")).alias("payment_method"),
    )

    gross = (F.col("quantity") * F.col("unit_price")).cast(MONEY)
    return (
        typed.withColumn("sale_date", F.to_date("transaction_ts"))
        .withColumn("gross_amount", gross)
        .withColumn(
            "net_amount", (F.col("gross_amount") - F.col("discount_amount")).cast(MONEY)
        )
    )


def apply_dq_rules(df: DataFrame) -> DataFrame:
    """Add ``_dq_failures``: the names of every rule the row fails."""
    checks = [
        F.when(F.coalesce(F.expr(condition), F.lit(False)), F.lit(name))
        for name, condition in DQ_RULES.items()
    ]
    return df.withColumn(
        "_dq_failures", F.filter(F.array(*checks), lambda x: x.isNotNull())
    )


def dq_summary(checked: DataFrame) -> DataFrame:
    """One row per rule with the failed and total row counts."""
    total = F.count(F.lit(1)).alias("total_rows")
    per_rule = [
        F.sum(F.array_contains("_dq_failures", name).cast("long")).alias(name)
        for name in DQ_RULES
    ]
    wide = checked.agg(total, *per_rule)
    stack = ", ".join(f"'{n}', `{n}`" for n in DQ_RULES)
    return wide.select(
        F.expr(f"stack({len(DQ_RULES)}, {stack}) AS (rule_name, failed_rows)"),
        "total_rows",
    ).select(
        "rule_name",
        F.coalesce("failed_rows", F.lit(0)).cast("long").alias("failed_rows"),
        F.col("total_rows").cast("long"),
    )


def split_valid(checked: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (valid rows in Silver shape, rejected rows in quarantine shape)."""
    is_valid = F.size("_dq_failures") == 0
    valid = checked.where(is_valid).select(*SILVER_COLUMNS)
    rejected = checked.where(~is_valid).select(
        *[F.col(f"raw_{c}").alias(c) for c in SOURCE_COLUMNS],
        "_dq_failures",
        "_delivery_date",
        "_revision",
        "_source_file_path",
        "_bronze_ingested_at",
    )
    return valid, rejected


def latest_revision(df: DataFrame) -> DataFrame:
    """Keep one row per business key: newest delivery date, then revision."""
    order = Window.partitionBy(*BUSINESS_KEY).orderBy(
        F.col("_delivery_date").desc(),
        F.col("_revision").desc(),
        F.col("_bronze_ingested_at").desc(),
        F.col("_source_file_path").desc(),
    )
    return (
        df.withColumn("_rank", F.row_number().over(order))
        .where("_rank = 1")
        .drop("_rank")
    )


# Silver MERGE: only replace a row with the same or a newer revision.
NEWER_OR_SAME_REVISION = (
    "s._delivery_date > t._delivery_date OR "
    "(s._delivery_date = t._delivery_date AND s._revision >= t._revision)"
)


# ----------------------------------------------------------------- Gold ----

def _money_sum(column: str) -> Column:
    return F.coalesce(F.sum(column), F.lit(0)).cast("DECIMAL(28,2)")


def _safe_divide(numerator: Column, denominator: Column, data_type: str) -> Column:
    return F.when(denominator != 0, (numerator / denominator).cast(data_type))


def daily_sales(silver: DataFrame) -> DataFrame:
    agg = silver.groupBy("sale_date", "currency").agg(
        F.countDistinct("transaction_id").alias("transactions"),
        F.count(F.lit(1)).alias("line_items"),
        F.sum("quantity").cast("long").alias("units_sold"),
        _money_sum("gross_amount").alias("gross_sales"),
        _money_sum("discount_amount").alias("discounts"),
        _money_sum("net_amount").alias("net_sales"),
        F.countDistinct("customer_id").alias("distinct_customers"),
        F.countDistinct("store_id").alias("active_stores"),
        F.countDistinct("product_id").alias("active_products"),
    )
    return agg.select(
        "sale_date",
        "currency",
        "transactions",
        "line_items",
        "units_sold",
        "gross_sales",
        "discounts",
        "net_sales",
        _safe_divide(F.col("net_sales"), F.col("transactions"), "DECIMAL(28,2)").alias(
            "avg_transaction_value"
        ),
        "distinct_customers",
        "active_stores",
        "active_products",
        F.current_timestamp().alias("_refreshed_at"),
    )


def product_daily_kpis(silver: DataFrame) -> DataFrame:
    agg = silver.groupBy("sale_date", "product_id", "currency").agg(
        F.countDistinct("transaction_id").alias("transactions"),
        F.sum("quantity").cast("long").alias("units_sold"),
        _money_sum("gross_amount").alias("gross_sales"),
        _money_sum("discount_amount").alias("discounts"),
        _money_sum("net_amount").alias("net_sales"),
        F.countDistinct("store_id").alias("stores_selling"),
    )
    rank = Window.partitionBy("sale_date", "currency").orderBy(
        F.col("net_sales").desc(), F.col("units_sold").desc()
    )
    return agg.select(
        "sale_date",
        "product_id",
        "currency",
        "transactions",
        "units_sold",
        "gross_sales",
        "discounts",
        "net_sales",
        _safe_divide(F.col("net_sales"), F.col("units_sold"), "DECIMAL(28,4)").alias(
            "avg_selling_price"
        ),
        "stores_selling",
        F.dense_rank().over(rank).cast("int").alias("net_sales_rank"),
        F.current_timestamp().alias("_refreshed_at"),
    )


def store_daily_kpis(silver: DataFrame) -> DataFrame:
    agg = silver.groupBy("sale_date", "store_id", "currency").agg(
        F.countDistinct("transaction_id").alias("transactions"),
        F.sum("quantity").cast("long").alias("units_sold"),
        _money_sum("gross_amount").alias("gross_sales"),
        _money_sum("discount_amount").alias("discounts"),
        _money_sum("net_amount").alias("net_sales"),
        F.countDistinct("product_id").alias("distinct_products"),
        F.countDistinct("customer_id").alias("distinct_customers"),
    )
    return agg.select(
        "sale_date",
        "store_id",
        "currency",
        "transactions",
        "units_sold",
        "gross_sales",
        "discounts",
        "net_sales",
        _safe_divide(F.col("net_sales"), F.col("transactions"), "DECIMAL(28,2)").alias(
            "avg_basket_value"
        ),
        _safe_divide(F.col("units_sold"), F.col("transactions"), "DECIMAL(18,2)").alias(
            "avg_units_per_transaction"
        ),
        _safe_divide(F.col("discounts"), F.col("gross_sales"), "DECIMAL(9,4)").alias(
            "discount_rate"
        ),
        "distinct_products",
        "distinct_customers",
        F.current_timestamp().alias("_refreshed_at"),
    )


GOLD_BUILDERS = {
    "gold.daily_sales": daily_sales,
    "gold.product_daily_kpis": product_daily_kpis,
    "gold.store_daily_kpis": store_daily_kpis,
}
