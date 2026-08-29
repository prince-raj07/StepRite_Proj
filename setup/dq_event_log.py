dbutils.widgets.text("catalog", "dev", "Target catalog")
dbutils.widgets.text("ingestion_pipeline_id", "9a249523-182d-4eed-9839-6cfaf0f6e1bf", "stepright-ingestion-pipeline ID")
dbutils.widgets.text("transformation_pipeline_id", "5a15b0b7-b094-4fca-86c7-404a2119a053", "stepright-transformation-pipeline ID")

catalog = dbutils.widgets.get("catalog")
ingestion_pipeline_id = dbutils.widgets.get("ingestion_pipeline_id")
transformation_pipeline_id = dbutils.widgets.get("transformation_pipeline_id")

if not ingestion_pipeline_id or not transformation_pipeline_id:
    raise ValueError(
        "Both pipeline IDs are required. Find them in each pipeline's Settings panel "
        "in the Lakeflow Pipelines Editor — this notebook won't guess them."
    )

spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.stepright.ingestion_event_log_raw AS
SELECT * FROM event_log("{ingestion_pipeline_id}")
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.stepright.transformation_event_log_raw AS
SELECT * FROM event_log("{transformation_pipeline_id}")
""")

print(f"Created {catalog}.stepright.ingestion_event_log_raw")
print(f"Created {catalog}.stepright.transformation_event_log_raw")
