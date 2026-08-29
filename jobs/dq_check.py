from datetime import datetime, timezone

dbutils.widgets.text("catalog", "dev", "Target catalog")
dbutils.widgets.text("run_date", datetime.now(timezone.utc).date().isoformat(), "Run date (YYYY-MM-DD)")

catalog = dbutils.widgets.get("catalog")
run_date = dbutils.widgets.get("run_date")

BRONZE_TABLES = [
    "bronze_orders", "bronze_order_items", "bronze_customers",
    "bronze_products", "bronze_categories", "bronze_clickstream", "bronze_inventory",
]

QUARANTINE_PAIRS = [
    ("bronze_orders_valid", "bronze_orders_quarantined"),
    ("bronze_order_items_valid", "bronze_order_items_quarantined"),
    ("bronze_customers_valid", "bronze_customers_quarantined"),
    ("bronze_products_valid", "bronze_products_quarantined"),
    ("bronze_categories_valid", "bronze_categories_quarantined"),
    ("bronze_clickstream_valid", "bronze_clickstream_quarantined"),
    ("bronze_inventory_valid", "bronze_inventory_quarantined"),
]

QUARANTINE_RATE_THRESHOLD = 0.5


def date_filter() -> str:
    return f"date(_ingested_at) = '{run_date}'"


failures = []

for table in BRONZE_TABLES:
    count = spark.table(f"{catalog}.stepright.{table}") \
        .filter(date_filter()) \
        .count()
    if count == 0:
        failures.append(f"{table} has zero rows for run_date={run_date} — ingestion may have failed silently.")

for valid_table, quarantined_table in QUARANTINE_PAIRS:
    filter_expr = date_filter()
    valid_count = spark.table(f"{catalog}.stepright.{valid_table}").filter(filter_expr).count()
    quarantined_count = spark.table(f"{catalog}.stepright.{quarantined_table}").filter(filter_expr).count()
    total = valid_count + quarantined_count
    if total > 0:
        rate = quarantined_count / total
        if rate > QUARANTINE_RATE_THRESHOLD:
            failures.append(
                f"{quarantined_table} quarantine rate for run_date={run_date} is {rate:.0%} "
                f"(threshold {QUARANTINE_RATE_THRESHOLD:.0%}) — {quarantined_count} of {total} rows."
            )

if failures:
    message = f"DQ gate failed for run_date={run_date}:\n" + "\n".join(f"  - {f}" for f in failures)
    print(message)
    raise Exception(message)

print(f"DQ gate passed for run_date={run_date} — {len(BRONZE_TABLES)} bronze tables checked, "
      f"{len(QUARANTINE_PAIRS)} quarantine pairs within threshold.")
