from src.infrastructure.logger import get_logger
from pyspark.sql import DataFrame
from src.gold.aggregator import build_city_summary

logger = get_logger(__name__)



def run_gold_pipeline(df: DataFrame) -> DataFrame:
    """
    Run all Gold layer transformations and aggregations.

    Args:
        df: Silver DataFrame.

    Returns:
        Gold DataFrame containing aggregated business metrics.
    """



    logger.info(
        "Starting Gold layer pipeline."
    )

    

    try:
        gold_df = build_city_summary(df)

        logger.info(
            "Gold layer pipeline completed successfully"
        )

        logger.info("\n========== Gold Layer Output ==========\n")
        gold_df.show(truncate=False)

        return gold_df
    
    except Exception:

        logger.exception(
            "Gold layer pipeline failed"
        )
        raise
    
