"""Checks that local Spark can write and read from ADLS Gen2."""

from spark_session import adls_path, get_spark

spark = get_spark()
test_path = adls_path("bronze", "_connection_test")

df = spark.createDataFrame([(1, "ok")], ["id", "status"])

df.write.format("delta").mode("overwrite").save(test_path)

print("ADLS response:", spark.read.format("delta").load(test_path).count())
spark.stop()
