
from pyspark.sql import SparkSession

from config.config import(
    AppConfig,
    SparkConfig,
)

def get_spark_session() -> SparkSession:
    """
    Create or return the application's SparkSession.

    Returns:
        SparkSession: Configured SparkSession instance.
    """
    spark = (
        SparkSession.builder
        .appName(AppConfig.APP_NAME)
        .master(SparkConfig.MASTER)
        .config(
            "spark.sql.shuffle.partitions",
            SparkConfig.SHUFFLE_PARTITIONS
        )
        .getOrCreate()
        )
    return spark