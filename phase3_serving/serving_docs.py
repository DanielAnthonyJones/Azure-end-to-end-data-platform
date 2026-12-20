"""Check partition-key cardinality/skew on Silver, then save 1,000 product documents locally."""

from pyspark.sql.functions import col
from spark_session import adls_path, get_spark

spark = get_spark()
silver = spark.read.format("delta").load(
    adls_path("silver", "consumer_electronics_sales")
)

# Check cardinality/skew between /product_id and /category as partition keys
print(
    "Rows:",
    silver.count(),
    ", distinct product_id:",
    silver.select("product_id").distinct().count(),
)
silver.groupBy("category").count().show()

# up to 1,000 docs with the required fields
docs = (
    silver.orderBy("ProductID")
    .limit(1000)
    .select(
        col("record_id").alias("id"),
        "product_id",  # partition key
        "category",
        col("ProductBrand").alias("brand"),
        "primary_metric",  # price USD
        "secondary_metric",  # satisfaction 1-5
        "target_label",  # PurchaseIntent 0/1
    )
)
docs.groupBy("category").count().show()
docs.coalesce(1).write.mode("overwrite").parquet("data/serving/cosmos_products")
spark.stop()
