"""Table definitions shared by the setup job and the pipeline notebooks.

Bronze tables are created by the ingestion notebook from the source file
header, so only ops, Silver and Gold tables are declared here.
"""

from __future__ import annotations

TABLES: dict[str, str] = {
    "ops.pipeline_watermark": """
        pipeline_name   STRING    NOT NULL COMMENT 'Consumer, for example silver.retail_sales',
        source_table    STRING    NOT NULL COMMENT 'Table the watermark points into',
        watermark_value STRING    NOT NULL COMMENT 'Timestamp or Delta version, as text',
        run_id          STRING,
        updated_at      TIMESTAMP NOT NULL
    """,
    "ops.dq_results": """
        run_id        STRING    NOT NULL,
        feed_id       STRING    NOT NULL,
        layer         STRING    NOT NULL,
        rule_name     STRING    NOT NULL,
        failed_rows   BIGINT    NOT NULL,
        total_rows    BIGINT    NOT NULL,
        checked_at    TIMESTAMP NOT NULL
    """,
    "silver.retail_sales": """
        transaction_id      STRING        NOT NULL,
        line_number         INT           NOT NULL,
        transaction_ts      TIMESTAMP     NOT NULL,
        sale_date           DATE          NOT NULL,
        store_id            STRING        NOT NULL,
        product_id          STRING        NOT NULL,
        customer_id         STRING,
        quantity            INT           NOT NULL,
        unit_price          DECIMAL(18,2) NOT NULL,
        discount_amount     DECIMAL(18,2) NOT NULL,
        gross_amount        DECIMAL(18,2) NOT NULL,
        net_amount          DECIMAL(18,2) NOT NULL,
        currency            STRING        NOT NULL,
        payment_method      STRING,
        _delivery_date      DATE          NOT NULL,
        _revision           INT           NOT NULL,
        _source_file_path   STRING        NOT NULL,
        _bronze_ingested_at TIMESTAMP     NOT NULL,
        _silver_updated_at  TIMESTAMP     NOT NULL,
        _run_id             STRING        NOT NULL
    """,
    "silver.retail_sales_quarantine": """
        transaction_id      STRING,
        line_number         STRING,
        transaction_ts      STRING,
        store_id            STRING,
        product_id          STRING,
        customer_id         STRING,
        quantity            STRING,
        unit_price          STRING,
        discount_amount     STRING,
        currency            STRING,
        payment_method      STRING,
        _dq_failures        ARRAY<STRING> NOT NULL,
        _delivery_date      DATE,
        _revision           INT,
        _source_file_path   STRING,
        _bronze_ingested_at TIMESTAMP,
        _quarantined_at     TIMESTAMP     NOT NULL,
        _run_id             STRING        NOT NULL
    """,
    "gold.daily_sales": """
        sale_date             DATE          NOT NULL,
        currency              STRING        NOT NULL,
        transactions          BIGINT        NOT NULL,
        line_items            BIGINT        NOT NULL,
        units_sold            BIGINT        NOT NULL,
        gross_sales           DECIMAL(28,2) NOT NULL,
        discounts             DECIMAL(28,2) NOT NULL,
        net_sales             DECIMAL(28,2) NOT NULL,
        avg_transaction_value DECIMAL(28,2),
        distinct_customers    BIGINT        NOT NULL,
        active_stores         BIGINT        NOT NULL,
        active_products       BIGINT        NOT NULL,
        _refreshed_at         TIMESTAMP     NOT NULL
    """,
    "gold.product_daily_kpis": """
        sale_date          DATE          NOT NULL,
        product_id         STRING        NOT NULL,
        currency           STRING        NOT NULL,
        transactions       BIGINT        NOT NULL,
        units_sold         BIGINT        NOT NULL,
        gross_sales        DECIMAL(28,2) NOT NULL,
        discounts          DECIMAL(28,2) NOT NULL,
        net_sales          DECIMAL(28,2) NOT NULL,
        avg_selling_price  DECIMAL(28,4),
        stores_selling     BIGINT        NOT NULL,
        net_sales_rank     INT           NOT NULL COMMENT '1 = best seller by net sales that day',
        _refreshed_at      TIMESTAMP     NOT NULL
    """,
    "gold.store_daily_kpis": """
        sale_date                 DATE          NOT NULL,
        store_id                  STRING        NOT NULL,
        currency                  STRING        NOT NULL,
        transactions              BIGINT        NOT NULL,
        units_sold                BIGINT        NOT NULL,
        gross_sales               DECIMAL(28,2) NOT NULL,
        discounts                 DECIMAL(28,2) NOT NULL,
        net_sales                 DECIMAL(28,2) NOT NULL,
        avg_basket_value          DECIMAL(28,2),
        avg_units_per_transaction DECIMAL(18,2),
        discount_rate             DECIMAL(9,4),
        distinct_products         BIGINT        NOT NULL,
        distinct_customers        BIGINT        NOT NULL,
        _refreshed_at             TIMESTAMP     NOT NULL
    """,
}

TABLE_PROPERTIES: dict[str, str] = {
    # Gold reads Silver changes through the Delta change data feed.
    "silver.retail_sales": "'delta.enableChangeDataFeed' = 'true'",
}

COMMENTS: dict[str, str] = {
    "ops.pipeline_watermark": "Incremental processing position per consumer",
    "ops.dq_results": "Data quality rule results per run",
    "silver.retail_sales": "Typed, validated retail sales lines; latest revision wins",
    "silver.retail_sales_quarantine": "Retail sales rows that failed data quality rules",
    "gold.daily_sales": "Daily sales totals by currency",
    "gold.product_daily_kpis": "Daily product KPIs",
    "gold.store_daily_kpis": "Daily store KPIs",
}


def qualified(catalog: str, name: str) -> str:
    schema, table = name.split(".")
    return f"`{catalog.replace('`', '``')}`.`{schema}`.`{table}`"


def create_statement(catalog: str, name: str) -> str:
    properties = TABLE_PROPERTIES.get(name)
    return (
        f"CREATE TABLE IF NOT EXISTS {qualified(catalog, name)} ("
        f"{TABLES[name]}) USING DELTA "
        f"COMMENT '{COMMENTS[name]}'"
        + (f" TBLPROPERTIES ({properties})" if properties else "")
    )


def require_tables(spark, catalog: str, names: list[str]) -> None:
    missing = [
        n for n in names if not spark.catalog.tableExists(f"{catalog}.{n}")
    ]
    if missing:
        raise RuntimeError(
            f"Missing tables {missing}. Run the ecom-setup-schemas job first."
        )
