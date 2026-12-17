"""For checking that local Spark can read the CSV and write/read a Delta table."""

from spark_session import get_spark

spark = get_spark()

# [TEST ONLY] Shows the Spark version and the Spark UI address
print("Spark version:", spark.version)
print("Spark UI:", spark.sparkContext.uiWebUrl)

# Read a CSV with headers with infferred schema
source_path = "data/raw/consumer_electronics_sales_data.csv"
df_raw = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load(source_path)
)

# Test in temporary local folder
test_table_path = "/tmp/delta_smoke"
df_raw.write.format("delta").mode("overwrite").save(test_table_path)


df_check = spark.read.format("delta").load(test_table_path)
df_check.limit(5).show()

print("Rows:", df_check.count())
input("Open http://localhost:4040 in your browser, then press Enter to stop...")
spark.stop()
