from pyspark.sql import DataFrame
from  src.infrastructure.logger import get_logger
from src.silver.transformer import ( 
    trim_string_columns,
    standardize_columns,
    cast_columns,
    add_metadata,
)
from config.config import DatasetConfig



logger = get_logger(__name__)

def run_silver_pipeline(
        df: DataFrame,
        )-> DataFrame:


    """
    Run all Silver layer transformations.

    Args:
        df: Bronze DataFrame.

    Returns:
        Transformed Silver DataFrame.
    """

    logger.info(
        "Starting Silver layer transformations."
    )


    try:


        # Trim leading and trailing whitespace
        df = trim_string_columns(df)



        # Standardize configured string columns
        df = standardize_columns(
            df,
            DatasetConfig.STANDARDIZE_COLUMNS)


        # Cast configured columns
        df = cast_columns(
            df,
            DatasetConfig.CAST_COLUMNS
              )

        # Add metadata columns
        df = add_metadata(df)


        logger.info("Silver layer transformations completed.")


        return df


    except Exception:
        logger.exception("Silver layer pipeline failed.")

        raise
