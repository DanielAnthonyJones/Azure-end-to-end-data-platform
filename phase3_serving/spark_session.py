import os

from delta import configure_spark_with_delta_pip
from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()  # [PLUMBING]
STORAGE_ACCOUNT = os.environ["AZURE_STORAGE_ACCOUNT"]  # [PLUMBING]
STORAGE_KEY = os.environ["AZURE_STORAGE_KEY"]  # [PLUMBING]

"""Builds the Spark session used by every Phase 1 script."""


# Helper that adds Delta to plain Spark to PC, required because not built in by default


def get_spark():
    builder = (
        SparkSession.builder.appName("SalesLakehouse")  # starts configuration
        .master("local[*]")  # run on this PC, using all CPU cores
        .config("spark.sql.shuffle.partitions", "8")
        .config(
            "spark.sql.session.timeZone", "UTC"
        )  # For identical timestamps across devices
        # For Delta Lake commands such as MERGE
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            f"spark.hadoop.fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net",
            STORAGE_KEY,
        )
    )

    return configure_spark_with_delta_pip(
        builder, extra_packages=["org.apache.hadoop:hadoop-azure:3.4.1"]
    ).getOrCreate()


def adls_path(container, path=""):
    """
    Constructs an ADLS Gen2 path.
    """

    return f"abfss://{container}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{path}"
