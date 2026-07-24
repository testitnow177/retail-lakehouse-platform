from pyspark.sql.functions import (
    col,
    trim,
    initcap,
    lower,
    current_timestamp,
)
from pyspark.sql.types import StringType


from  src.infrastructure.logger import get_logger

logger = get_logger(__name__)


def trim_string_columns(df):

    logger.info("Starting trim operation on the string columns.")
   
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            logger.info("Trimming column: %s", field.name)

            df = df.withColumn(
                field.name,
                trim(col(field.name))
            )
    logger.info("Trim operation completed.")
    return df







def standardize_columns(df, columns):

    
    logger.info("Starting standardization of configured columns.")

    for column in columns:

        
        
        df = df.withColumn(
                column,
                initcap(lower(col(column)))
        )
        logger.info("Completed standardization of configured columns.")

    return df




def cast_columns(df, my_dict):

    logger.info("Starting data type casting.")

    for column, data_type in my_dict.items():

        logger.info(
            "Casting columns %s to %s",
            column,
            data_type
        )


        df = df.withColumn(
            column,
            col(column).cast(data_type)
        )

    logger.info("Complete data type casting")

    return df




def add_metadata(df):

    logger.info("Starting metadata addition.")

    df= df.withColumn(
        "processed_timestamp",
        current_timestamp()
    )

    logger.info("Metadata column added successfully")

    return df