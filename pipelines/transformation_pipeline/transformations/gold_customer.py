from datetime import timezone, datetime
from pyspark import pipelines as dp
from gold_customer_logic import compute_customer_360

@dp.materialized_view(
    name="gold_customer_360"
)
def gold_customer_360():
    return compute_customer_360(
        customers_df=spark.read.table("silver_customers"),
        orders_df=spark.read.table("silver_orders"),
        as_of_date=datetime.now(timezone.utc).date(),
    )
