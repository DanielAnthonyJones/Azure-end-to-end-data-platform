"""Builds the Spark session used by every Phase 1 script."""

# Helper that adds Delta to plain Spark to PC, required because not built in by default

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def get_spark():
    builder = (
        SparkSession.builder.appName("SalesLakehouse")  # starts configuration
        .master("local[*]")  # run on this PC, using all CPU cores
        .config("spark.sql.shuffle.partitions", "8")
        # For Delta Lake commands suchs as MERGE
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()
