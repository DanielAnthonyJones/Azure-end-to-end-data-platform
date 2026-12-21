"""Export cleaned Silver records to  CSV for Azure Data Explorer ."""

from spark_session import adls_path, get_spark

spark = get_spark()
silver = spark.read.format("delta").load(
    adls_path("silver", "consumer_electronics_sales")
)

print("Rows exported:", silver.count())
silver.toPandas().to_csv("data/serving/silver_for_adx.csv", index=False)
spark.stop()
