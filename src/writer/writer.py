"""
Data Writer Module

Purpose:
    Write Spark DataFrame to supported storage formates.


Responsibilities:
    - Write DataFrames
    - Support multiple output formats
    - Log write operations

This module shoule NOT:
    - Read data
    - Validate data
    - Transform date
    - Apply business rules
"""


from pyspark.sql import DataFrame

from src.infrastructure.logger import get_logger

logger = get_logger(__name__)


def write_data(
        df: DataFrame,
        output_path:str,
        file_format: str="parquet",
        mode: str = "overwrite",
        **options,
) -> None:
    """
    Write a Spark DataFrame to the specified output path

    Args:
        df: Spark DataFrame to write.
        output_path: Destination path.
        file_format: Output file format.
        mode: Write mode.
        **options: Spark writer options.
    """

    try:
        logger.info(
            "Writing DataFrame to %s in %s format.",
            output_path,
            file_format,
        )
        (
            df.write
            .format(file_format)
            .mode(mode)
            .options(**options)
            .save(output_path)
        )

        logger.info(
            "Successfully wrote DataFrame to %s",
            output_path,
        )
    except Exception:
        logger.exception(
            "failed to write data to %s",
            output_path,
        )
        raise