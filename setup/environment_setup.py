dbutils.widgets.text("catalog", "dev", "Catalog")
catalog = dbutils.widgets.get("catalog")
print(f"Running environment setup for catalog: {catalog}")

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")

display(spark.sql(f"SHOW CATALOGS LIKE '{catalog}'"))

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.stepright")

display(spark.sql(f"SHOW SCHEMAS IN {catalog} LIKE 'stepright'"))

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.stepright.landing")

landing_root = f"/Volumes/{catalog}/stepright/landing"

subfolders = [
    "orders_cdc",
    "order_items_cdc",
    "customers_cdc",
    "products",
    "categories",
    "clickstream",
    "inventory",
]

for folder in subfolders:
    dbutils.fs.mkdirs(f"{landing_root}/{folder}")
    print(f"Created: {landing_root}/{folder}")

display(dbutils.fs.ls(landing_root))
