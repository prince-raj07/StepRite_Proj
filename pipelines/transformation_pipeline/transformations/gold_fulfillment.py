from pyspark import pipelines as dp
from gold_fulfillment_logic import compute_fulfillment_health

@dp.materialized_view(
    name="gold_fulfillment_health"
)
def gold_fulfillment_health():
    return compute_fulfillment_health(spark.read.table("silver_orders"))
