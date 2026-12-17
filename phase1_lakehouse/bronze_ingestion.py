"""Ingesting the original Kaggle CSV from ADLS into a Delta table."""

from pyspark.sql.functions import current_timestamp, input_file_name, lit
from spark_session import adls_path, get_spark  # [PLUMBING]

spark = get_spark()

source_path = adls_path("bronze", "consumer_electronics_sales_data.csv")
bronze_table_path = adls_path("bronze", "consumer_electronics_sales")

df_raw = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .load(source_path)
)


expected_columns = [
    "ProductID",
    "ProductCategory",
    "ProductBrand",
    "ProductPrice",
    "CustomerAge",
    "CustomerGender",
    "PurchaseFrequency",
    "CustomerSatisfaction",
    "PurchaseIntent",
]
assert df_raw.columns == expected_columns, f"Unexpected columns: {df_raw.columns}"


df_bronze = (
    df_raw.withColumn("ingest_timestamp", current_timestamp())
    .withColumn("source_file", input_file_name())
    .withColumn(
        "source_dataset_url",
        lit(
            "https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset"
        ),
    )
    .withColumn("source_version", lit("1"))
    .withColumn("source_licence", lit("Attribution 4.0 International (CC BY 4.0)"))
    .withColumn("source_is_synthetic", lit(True))
)


df_bronze.write.format("delta").mode("overwrite").save(bronze_table_path)
print("Bronze table was written to:", bronze_table_path)

# Reread for report
df_report = spark.read.format("delta").load(bronze_table_path)
df_report.printSchema()
print("Source CSV rows:", df_raw.count())
print("Bronze rows:", df_report.count())
df_report.limit(5).show(truncate=False)

spark.stop()
