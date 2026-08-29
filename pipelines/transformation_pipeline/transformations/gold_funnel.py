from pyspark import pipelines as dp
from gold_funnel_logic import compute_funnel_analysis

@dp.materialized_view(
    name="gold_funnel_analysis"
)
def gold_funnel_analysis():
    return compute_funnel_analysis(spark.read.table("silver_clickstream"))
