"""RDD and Dataframe comparison"""

import time

from pyspark.sql.functions import col
from spark_session import adls_path, get_spark

spark = get_spark()
sc = spark.sparkContext  # entry point for RDDs

silver_table_path = adls_path("silver", "consumer_electronics_sales")
df_silver = (
    spark.read.format("delta")
    .load(silver_table_path)
    .select("ProductCategory", "ProductBrand", "CustomerSatisfaction")
)
df_silver.count()  # Claude suggested this line, I semi understand its needed due to lazy evaluation


def run_rdd():
    # based on lecture 5
    rdd_counts = (
        df_silver.rdd.filter(lambda row: row["CustomerSatisfaction"] <= 2)
        .map(lambda row: ((row["ProductCategory"], row["ProductBrand"]), 1))
        .reduceByKey(lambda a, b: a + b)
    )
    return rdd_counts, rdd_counts.collect()


def run_dataframe():
    # based on lecture 5
    df_counts = (
        df_silver.filter(col("CustomerSatisfaction") <= 2)
        .groupBy("ProductCategory", "ProductBrand")
        .count()
    )
    return df_counts, df_counts.collect()


#  Time each 3 times
rdd_times, df_times = [], []
for i in range(3):
    sc.setJobDescription(f"RDD version run {i + 1}")  # Labelling the job in Spark UI
    start = time.perf_counter()
    rdd_counts, rdd_result = run_rdd()
    rdd_times.append(time.perf_counter() - start)

    sc.setJobDescription(f"DataFrame version run {i + 1}")
    start = time.perf_counter()
    df_counts, df_result = run_dataframe()
    df_times.append(time.perf_counter() - start)

# Both need to give the same answers
rdd_dict = {key: value for key, value in rdd_result}
df_dict = {
    (row["ProductCategory"], row["ProductBrand"]): row["count"] for row in df_result
}
assert rdd_dict == df_dict, "RDD and DataFrame results differ"
print("Groups:", len(df_dict), ", Rows with satisfaction <= 2:", sum(df_dict.values()))

# RDD
print("\nRDD: toDebugString()")
print(rdd_counts.toDebugString().decode("utf-8"))

# Dataframe
print("\nDataFrame: explain(extended=True)")
df_counts.explain(extended=True)

print("\nTimes in seconds")
print("RDD runs:", [round(t, 3) for t in rdd_times])
print("DataFrame runs:", [round(t, 3) for t in df_times])

df_counts.orderBy("ProductCategory", "ProductBrand").show(25)

input()  # To make sure the UI is still up before stopping
spark.stop()
