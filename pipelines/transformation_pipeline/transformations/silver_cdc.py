from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr

from utilities.helpers import bronze_table


ORDERS_RULES = {
    "valid_order_status": "order_status IN ('pending','confirmed','shipped','delivered','cancelled','returned')",
    "discount_consistency": "(discount_code IS NULL AND discount_amount IS NULL) OR (discount_code IS NOT NULL AND discount_amount IS NOT NULL AND discount_amount > 0)",
}

@dp.view
def orders_change_feed():
    return (
        spark.readStream.table(bronze_table("bronze_orders_valid"))
        .filter(col("after").isNotNull())
        .select("after.*", "op", "ts_ms")
        .withColumn("order_date", col("order_date").cast("timestamp"))
        .withColumn("updated_at", col("updated_at").cast("timestamp"))
    )


dp.create_streaming_table(
    name="silver_orders",
    expect_all=ORDERS_RULES,
)

dp.create_auto_cdc_flow(
    target="silver_orders",
    source="orders_change_feed",
    keys=["order_id"],
    sequence_by="ts_ms",
    stored_as_scd_type=2,
    ignore_null_updates=True,
    except_column_list= ["op"]
)


CUSTOMERS_RULES = {
    "valid_loyalty_tier": "loyalty_tier IN ('bronze','silver','gold','platinum')",
    "registration_not_future": "registration_date <= current_timestamp()",
    "customer_min_age": "months_between(current_date(), date_of_birth) >= 18 * 12",
}

@dp.view
def customers_change_feed():
    return (
        spark.readStream.table(bronze_table("bronze_customers_valid"))
        .filter(col("after").isNotNull())
        .select("after.*", "op", "ts_ms")
        .withColumn("date_of_birth", col("date_of_birth").cast("date"))
        .withColumn("registration_date", col("registration_date").cast("timestamp"))
        .withColumn("updated_at", col("updated_at").cast("timestamp"))
    )

dp.create_streaming_table(
    name="silver_customers",
    expect_all=CUSTOMERS_RULES,
)

dp.create_auto_cdc_flow(
    target="silver_customers",
    source="customers_change_feed",
    keys=["customer_id"],
    sequence_by="ts_ms",
    stored_as_scd_type=2,
    ignore_null_updates=True,
    except_column_list= ["op"]
)


ORDER_ITEMS_RULES = {
    "return_has_reason": "NOT (return_requested = true AND return_reason IS NULL)",
    "line_total_matches": "ABS(line_total - (quantity * unit_price)) < 0.01",
}
ORDER_ITEMS_QUARANTINE_RULE = "NOT (line_total_matches)"

@dp.view
def order_items_change_feed():
    return (
        spark.readStream.table(bronze_table("bronze_order_items_valid"))
        .filter(col("after").isNotNull())
        .select("after.*", "op", "ts_ms")
    )

dp.create_streaming_table(
    name="silver_order_items_all",
    expect_all=ORDER_ITEMS_RULES,
)

dp.create_auto_cdc_flow(
    target="silver_order_items_all",
    source="order_items_change_feed",
    keys=["order_item_id"],
    sequence_by="ts_ms",
    stored_as_scd_type=1,
    except_column_list= ["op"]
)

@dp.table(private=True)
def silver_order_items_quality_check():
    return (
        spark.readStream.table("silver_order_items_all")
        .withColumn("line_total_matches", expr(ORDER_ITEMS_RULES["line_total_matches"]))
        .withColumn("is_quarantined", expr(f"NOT ({ORDER_ITEMS_RULES['line_total_matches']})"))
    )

@dp.table(
    name="silver_order_items",
    schema="""
        order_item_id STRING NOT NULL,
        order_id STRING,
        product_id STRING,
        sku STRING,
        quantity LONG,
        unit_price DOUBLE,
        line_total DOUBLE,
        return_requested BOOLEAN,
        return_reason STRING,
        op STRING,
        ts_ms LONG,
        CONSTRAINT pk_silver_order_items PRIMARY KEY (order_item_id)
    """,
)
def silver_order_items():
    return (
        spark.read.table("silver_order_items_quality_check")
        .filter("is_quarantined = false")
        .drop("line_total_matches", "is_quarantined")
    )

@dp.table(
    name="silver_order_items_quarantined",
)
def silver_order_items_quarantined():
    return (
        spark.read.table("silver_order_items_quality_check")
        .filter("is_quarantined = true")
        .drop("line_total_matches", "is_quarantined")
    )
