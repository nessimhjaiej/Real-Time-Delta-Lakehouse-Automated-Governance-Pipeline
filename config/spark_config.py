import logging
import os
import sys

from pyspark.sql import SparkSession

from config import lake

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_spark_session(app_name: str = "RealtimeGovernanceEngine") -> SparkSession:
    """
    Constructs or binds to a cloud-agnostic PySpark Session.

    Environment Control:
    - EXECUTION_ENV="local": Configures Delta Lake 3.x, S3A (MinIO or AWS S3, see config/lake.py), and
      Kafka connector JARs.
    - EXECUTION_ENV="databricks": Binds to the active Databricks managed
      SparkContext & Unity Catalog.
    """
    env = os.getenv("EXECUTION_ENV", "local").lower().strip()
    logger.info(f"Initializing Spark Factory in '{env}' mode...")

    if env == "databricks":
        # Databricks manages Spark & Unity Catalog natively
        try:
            spark = (
                SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
            )
            logger.info("Successfully attached to active Databricks SparkSession.")
            return spark
        except Exception as e:
            logger.error(f"Failed to bind to Databricks execution environment: {e}")
            raise RuntimeError("Databricks SparkSession unavailable.") from e

    elif env == "local":
        builder = (
            SparkSession.builder.appName(app_name)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            # Local mode only talks to itself. Pinning the driver to loopback
            # avoids an intermittent BlockManager NullPointerException at
            # startup on Windows machines with several network adapters.
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config(
                "spark.jars.packages",
                "io.delta:delta-spark_2.12:3.1.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "io.openlineage:openlineage-spark_2.12:1.34.0",
            )
            # OpenLineage: every read/write this session does gets emitted to
            # Marquez automatically. Fire-and-forget -- if Marquez is down,
            # events are dropped and the Spark job is unaffected.
            .config(
                "spark.extraListeners",
                "io.openlineage.spark.agent.OpenLineageSparkListener",
            )
            .config("spark.openlineage.transport.type", "http")
            .config(
                "spark.openlineage.transport.url",
                os.getenv("OPENLINEAGE_URL", "http://localhost:5000"),
            )
            .config("spark.openlineage.namespace", "realtime-governance-engine")
        )

        # Storage: MinIO or real S3, chosen by LAKE_BACKEND (see config/lake.py).
        for key, value in lake.spark_s3a_options().items():
            builder = builder.config(key, value)

        spark = builder.getOrCreate()
        logger.info(f"Local PySpark Session active. Spark Version: {spark.version}")
        return spark

    else:
        raise ValueError(
            f"Invalid EXECUTION_ENV='{env}'. "
            "Supported values are 'local' or 'databricks'."
        )


if __name__ == "__main__":
    # Smoke test for local execution
    os.environ["EXECUTION_ENV"] = "local"
    spark_session = get_spark_session()

    print("\n--- Spark Environment Diagnostics ---")
    print(f"Spark Version: {spark_session.version}")
    print(f"Application Name: {spark_session.sparkContext.appName}")
    print(f"Master: {spark_session.sparkContext.master}")
