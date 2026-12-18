"""SCD Type 2 history for Dim_ProductState, specifically one atomic Delta MERGE required."""

import random

from pyspark.sql.functions import col, lit
from spark_session import adls_path, get_spark

spark = get_spark()

silver_table_path = adls_path("silver", "consumer_electronics_sales")
dim_path = adls_path("silver", "Dim_ProductState")

# Documented settings
SEED = 123
NUM_OF_CHANGES = 500
FIRST_VALID_FROM = "2025-01-01 00:00:00"
CHANGE_TIMESTAMP = "2025-04-01 00:00:00"  #  rerunning gives the same result

df_silver = spark.read.format("delta").load(silver_table_path)
df_original = (
    df_silver.select("product_id", "scd_value")
    .withColumn("is_current", lit(True))
    .withColumn("valid_from", lit(FIRST_VALID_FROM).cast("timestamp"))
    .withColumn("valid_to", lit(None).cast("timestamp"))
)
df_original.write.format("delta").mode("overwrite").partitionBy("is_current").save(
    dim_path
)

#  Making 500 price changes

products = (
    df_silver.select("product_id", "scd_value")
    .orderBy(col("product_id").cast("long"))
    .collect()
)
rng = random.Random(SEED)
x = rng.sample(products, NUM_OF_CHANGES)
updates = []
for row in x:
    pct_change = rng.choice([-0.15, -0.10, -0.05, 0.05, 0.10, 0.15])
    updates.append((row["product_id"], round(row["scd_value"] * (1 + pct_change), 2)))

df_updates = spark.createDataFrame(updates, ["product_id", "scd_value"]).withColumn(
    "change_timestamp", lit(CHANGE_TIMESTAMP).cast("timestamp")
)


# Rows that have changed
df_current = spark.read.format("delta").load(dim_path).filter("is_current = true")
df_new_versions = (
    df_updates.alias("updates")
    .join(df_current.alias("current"), "product_id")
    .where("updates.scd_value <> current.scd_value")
    .select("updates.*")
)

# merge_key = NULL doesnt seem to work
df_staged = df_new_versions.withColumn("merge_key", col("product_id")).unionByName(
    df_new_versions.withColumn("merge_key", lit(None).cast("string"))
)

# Tutorial 3 - temporary view so SQL can use
df_staged.createOrReplaceTempView("staged_updates")

num_changes = df_new_versions.count()
example_id = df_new_versions.orderBy(col("product_id").cast("long")).first()[
    "product_id"
]

# One atomic merge

spark.sql(f"""
    MERGE INTO delta.`{dim_path}` AS target
    USING staged_updates AS source
    ON target.product_id = source.merge_key
    WHEN MATCHED AND target.is_current = true THEN
      UPDATE SET is_current = false, valid_to = source.change_timestamp
    WHEN NOT MATCHED THEN
      INSERT (product_id, scd_value, is_current, valid_from, valid_to)
      VALUES (source.product_id, source.scd_value, true, source.change_timestamp, NULL)
""")

# For Report
df_dim = spark.read.format("delta").load(dim_path)
print("Changes:", num_changes)
print("Total rows:", df_dim.count())
print("Current rows:", df_dim.filter("is_current = true").count())
print("Old rows:", df_dim.filter("is_current = false").count())
print("Distinct products:", df_dim.select("product_id").distinct().count())

# Show the details of a specific product id that was changed
df_dim.filter(col("product_id") == example_id).orderBy("valid_from").show(
    truncate=False
)

#  Delta transaction log, one per atomic write
spark.sql(f"DESCRIBE HISTORY delta.`{dim_path}`").select(
    "version", "operation", "operationMetrics"
).show(truncate=False)

spark.stop()
