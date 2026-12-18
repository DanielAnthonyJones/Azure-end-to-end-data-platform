"""Perform type casting, quarantine bad rows, and write a Delta table partitioned by category."""

from pyspark.sql.functions import (
    col,
    concat,
    format_string,
    lit,
    timestamp_seconds,
    trim,
)
from pyspark.sql.functions import min as spark_min
from spark_session import adls_path, get_spark

spark = get_spark()

bronze_table_path = adls_path("bronze", "consumer_electronics_sales")
silver_table_path = adls_path("silver", "consumer_electronics_sales")
quarantine_path = adls_path("silver", "quarantine_consumer_electronics_sales")

# Documented settings for generated deterministic timestamps
REPLAY_START = 1735689600  # These seconds equate to 2025-01-01 00:00:00 UTC
STEP_SECONDS = 864  # Will equate to 100 records a day

df_bronze = spark.read.format("delta").load(bronze_table_path)

# Casting

df_typed = (
    df_bronze.withColumn("ProductID", col("ProductID").cast("long"))
    .withColumn("ProductPrice", col("ProductPrice").cast("double"))
    .withColumn("CustomerAge", col("CustomerAge").cast("int"))
    .withColumn("CustomerGender", col("CustomerGender").cast("int"))
    .withColumn("PurchaseFrequency", col("PurchaseFrequency").cast("int"))
    .withColumn("CustomerSatisfaction", col("CustomerSatisfaction").cast("int"))
    .withColumn("PurchaseIntent", col("PurchaseIntent").cast("int"))
)

# Starts with Lowest ProductID for timestamps
lowest_product_id = df_typed.agg(spark_min("ProductID")).first()[0]


df = (
    df_typed.withColumn("record_id", concat(lit("r-"), col("ProductID").cast("string")))
    .withColumn("product_id", trim(col("ProductID").cast("string")))
    .withColumn("category", col("ProductCategory"))
    .withColumn("primary_metric", col("ProductPrice"))
    .withColumn("secondary_metric", col("CustomerSatisfaction").cast("double"))
    .withColumn("target_label", col("PurchaseIntent"))
    .withColumn(
        "event_timestamp",
        timestamp_seconds(
            lit(REPLAY_START)
            + (col("ProductID") - lit(lowest_product_id)) * lit(STEP_SECONDS)
        ),
    )
    .withColumn(
        "summary_context",
        format_string(
            "%s [%s] priced at %.2f USD has a customer satisfaction rating of %d out of 5.",
            col("ProductCategory"),
            col("ProductBrand"),
            col("ProductPrice"),
            col("CustomerSatisfaction"),
        ),
    )
    .withColumn("scd_value", col("ProductPrice"))
    # Visibly document the generated columns for the report
    .withColumn("generated_columns", lit("event_timestamp,summary_context"))
    .withColumn("event_timestamp_is_synthetic", lit(True))
)

# Quarantine / keep invalid rows instead of deleting
is_valid = (
    col("product_id").isNotNull()
    & (col("product_id") != "")
    & col("primary_metric").isNotNull()
    & col("target_label").isin(0, 1)
)

df_valid = df.filter(is_valid)
df_invalid = df.filter(~is_valid).withColumn("rejection_reason", lit("invalid_field"))

# Duplicate product_id is quarantined. (However it does not happen in this dataset)
duplicate_ids = (
    df_valid.groupBy("product_id").count().filter(col("count") > 1).select("product_id")
)
df_silver = df_valid.join(duplicate_ids, on="product_id", how="left_anti")
df_duplicates = df_valid.join(
    duplicate_ids, on="product_id", how="left_semi"
).withColumn("rejection_reason", lit("duplicate_product_id"))

df_quarantine = df_invalid.unionByName(df_duplicates)

# One folder per category
df_silver.write.format("delta").mode("overwrite").partitionBy("category").save(
    silver_table_path
)
df_quarantine.write.format("delta").mode("overwrite").save(quarantine_path)

# For report
print("Bronze rows:", df_bronze.count())
print("Rejected for invalid fields:", df_invalid.count())
print("Rejected for duplicate product_id:", df_duplicates.count())
print("Silver rows:", df_silver.count())

df_check = spark.read.format("delta").load(silver_table_path)
df_check.printSchema()
df_check.groupBy("category").count().orderBy("category").show()
df_check.groupBy("CustomerSatisfaction").count().orderBy("CustomerSatisfaction").show()
df_check.select(
    "record_id",
    "product_id",
    "category",
    "primary_metric",
    "secondary_metric",
    "target_label",
    "event_timestamp",
    "summary_context",
    "scd_value",
).orderBy("ProductID").show(5, truncate=False)

spark.stop()
