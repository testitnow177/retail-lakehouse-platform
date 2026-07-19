"""
Data reader Module

Purpose:
    Read data from supported file formats and return a Spark DataFrame.

Responsibilities:
    - Read CSV files
    - Read Parquet files
    - Log read operations
    - Return DataFrame


This module should NOT:
    - Validate data
    - Transform data
    - Write data
    - Apply business rule

"""

from pyspark.sql import (
    SparkSession,
    DataFrame,
)


from src.infrastructure.logger import get_logger

logger = get_logger(__name__)


def read_data(
        spark: SparkSession,
        file_path: str,
        file_format: str = "csv",
        **options,
) -> DataFrame:
    
    """
    Read data from the specified file and return a Spark DataFrame.

    Args:
        spark: Active SparkSession.
        file_path: Path of the input file.
        file_format: Input file format (csv, parquet).
        **options: Spark reader options.

    Returns:
        Spark DataFrame.
    """

    try: 
        logger.info(
            "Reading %s file from %s ",
            file_format,
            file_path,
        )
        
        df = (
            spark.read
            .format(file_format)
            .options(**options)
            .load(file_path)
        )

        logger.info(
            "Successfully read data from %s",
            file_path,   
        )

        return df


    except Exception:
        logger.exception(
            "Failed to read data from %s",
            file_path,
        )
        raise