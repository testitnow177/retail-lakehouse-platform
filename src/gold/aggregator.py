from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    count,
    avg,
    collect_set,
    concat_ws,
    
)
from src.infrastructure.logger import get_logger

logger = get_logger(__name__)


def build_city_summary(
        df: DataFrame
    ) -> DataFrame:

    """
    Aggregate customer data at the city level.

    Args:
        df: Silver DataFrame.

    Returns:
        Gold DataFrame containing city-level summary metrics.
    """

    logger.info("Building city summary.")

    gold_df = ( 
        df.groupBy("city")
        .agg(
            count("*").alias("total_customers"),
            avg("age").alias("average_age"),
            collect_set("name").alias("customer_names")
        )
         .withColumn(
            "customer_names",
            concat_ws(", ", "customer_names")
           )
    )

    logger.info("City summary created successfully.")
    
    return gold_df

    
    
    


