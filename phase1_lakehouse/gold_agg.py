"""Aggregate Silver data into Gold tables."""

from pyspark.sql.functions import avg, count, countDistinct
from pyspark.sql.functions import round as spark_round
from spark_session import adls_path, get_spark

spark = get_spark()

silver_table_path = adls_path("silver", "consumer_electronics_sales")
gold_product_path = adls_path("gold", "product_summary")
gold_category_path = adls_path("gold", "category_summary")

df_silver = spark.read.format("delta").load(silver_table_path)

df_product_summary = df_silver.groupBy("category", "product_id").agg(
    count("*").alias("record_count"),
    spark_round(avg("primary_metric"), 2).alias("avg_price_usd"),
    spark_round(avg("secondary_metric"), 2).alias("avg_satisfaction_1_to_5"),
    spark_round(avg("target_label"), 4).alias("positive_target_rate"),
)

# Category level summary is useful because each product only appears once in the dataset

df_category_summary = df_silver.groupBy("category").agg(
    count("*").alias("record_count"),
    countDistinct("product_id").alias("distinct_products"),
    spark_round(avg("primary_metric"), 2).alias("avg_price_usd"),
    spark_round(avg("secondary_metric"), 2).alias("avg_satisfaction_1_to_5"),
    spark_round(avg("target_label"), 4).alias("positive_target_rate"),
)


df_product_summary.write.format("delta").mode("overwrite").save(gold_product_path)
df_category_summary.write.format("delta").mode("overwrite").save(gold_category_path)

# For report
print(
    "Product summary rows:", spark.read.format("delta").load(gold_product_path).count()
)
spark.read.format("delta").load(gold_product_path).orderBy(
    "category", "product_id"
).show(5)
spark.read.format("delta").load(gold_category_path).orderBy("category").show()

spark.stop()
