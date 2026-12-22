import os
import sys
from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Local Spark session, with Delta Lake when its jar can be resolved.

    Tests that need Delta use the ``delta_spark`` fixture, which skips when the
    jar was not available (for example offline).
    """
    # Same interpreter pinning as config/spark_config.py.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    def build(with_delta: bool) -> SparkSession:
        builder = (
            SparkSession.builder.master("local[1]")
            .appName("unit-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
        )
        if with_delta:
            builder = (
                builder.config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
                .config(
                    "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
                )
                .config(
                    "spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog",
                )
            )
        return builder.getOrCreate()

    try:
        session = build(with_delta=True)
        session.range(1).count()  # fails here if the Delta jar is missing
    except Exception:  # noqa: BLE001 - any startup failure means "no Delta"
        SparkSession.builder.getOrCreate().stop()
        session = build(with_delta=False)
    yield session
    session.stop()


@pytest.fixture(scope="session")
def delta_spark(spark: SparkSession) -> SparkSession:
    if "DeltaSparkSessionExtension" not in spark.conf.get("spark.sql.extensions", ""):
        pytest.skip("Delta Lake jar not available")
    return spark
