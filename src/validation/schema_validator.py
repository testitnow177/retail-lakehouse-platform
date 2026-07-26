from src.infrastructure.logger import get_logger
from pyspark.sql import DataFrame

logger = get_logger(__name__)


def validate_schema(
    df: DataFrame,
    expected_columns: list[str],
) -> None:
    """
    Validate that the DataFrame schema matches the expected schema.

    Args:
        df: Input Spark DataFrame to validate.
        expected_columns: List of expected column names.

    Raises:
        ValueError:
            If the DataFrame columns do not match the expected schema.
    """

    actual_columns = df.columns

    logger.info("Validating DataFrame schema")
    logger.info("Expected Columns: %s", expected_columns)
    logger.info("Actual Columns: %s", actual_columns)


    if actual_columns != expected_columns:
        logger.error(
            "Schema validation failed. Expected: %s, Actual: %s",
            expected_columns,
            actual_columns,
        )

        raise ValueError(
            f"Schema validation failed. "
            f"Expected columns: {expected_columns}. "
            f"Actual columns: {actual_columns}."
        )
    logger.info("Schema validation passed.")















