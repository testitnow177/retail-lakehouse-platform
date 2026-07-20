from pyspark.sql import DataFrame
from pyspark.sql.functions import col
from src.infrastructure.logger import get_logger

logger = get_logger(__name__)


def validate_required_columns(
        df: DataFrame,
        required_columns: list[str],
) -> None:
    
    """
    Validate that required columns to not contain null values.

    Args:
        df: Input spark DataFrame.
        required_columns: List of columns that must not contain null values.


    Raies:
        ValueError:
         If any required column contans null values.
    """
    logger.info(
        "Started required column validation."
    )

    for column_name  in required_columns:
        logger.info("Checking column: %s", 
                    column_name,)

        null_count =(
            df.filter(
                col(column_name).isNull()
            ).count()
        )

        if null_count > 0:
            logger.error(
                "Column '%s' contains %d null values.",
                column_name,
                null_count,
        )

            raise ValueError(
                f"Required column '{column_name}' contains {null_count} null values."
            )
    
    logger.info(
        "Required column validation passed."
    )

  