from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    lit,
)


from src.infrastructure.logger import get_logger


logger = get_logger(__name__)


def validate_required_columns(
        df: DataFrame,
        required_columns: list[str],
) -> DataFrame:



    logger.info(
        "Started required column validation."
    )



    all_invalid_df = None

    for column_name in required_columns:

        logger.info(
            "Checking column: %s",
            column_name,
        )

        invalid_null_df = (
            df.filter(
                col(column_name).isNull()
            )
            .withColumn(
                "validation_type",
                lit("REQUIRED_COLUMN")
            )
            .withColumn(
                "validation_reason",
                lit(f"Column '{column_name}' contains NULL")
            )
        )

        if all_invalid_df is None:
            all_invalid_df = invalid_null_df
        else:
            all_invalid_df = all_invalid_df.unionByName(invalid_null_df)

    logger.info(
        "Required column validation completed."
    )

    return all_invalid_df




def validate_duplicates(
    df: DataFrame,
    unique_columns: list[str],
) -> DataFrame:
    """
    Identify duplicate records based on the configured
    unique columns.

    Returns:
        DataFrame containing duplicate records with
        validation metadata.
    """


    logger.info(
        "Started duplicate validation."
    )



    # Step 1: Find duplicate keys
    duplicate_keys_df = (
        df.groupBy(unique_columns)
          .count()
          .filter(col("count") > 1)
          .drop("count")
    )      

    # Step 2: Get complete duplicate records
    duplicate_df = (
        df.join(
            duplicate_keys_df,
            on=unique_columns,
            how="inner"
        )
            

        .withColumn(
            "validation_type",
            lit("DUPLICATE")
        )
        .withColumn(
            "validation_reason",
            lit(f"Duplicate record based on column(s): {', '.join(unique_columns)}"
        )
    )
    )

    logger.info(
        "Duplicate validation completed."
    )

    return duplicate_df




def validate_business_rules(
        df: DataFrame,
) -> DataFrame:
    
    logger.info(
        "Started business rule validation."
        )



    invalid_records_df = (
        df.filter(
            (col("age") < 0) |
            (col("age") > 120)
        )
        .withColumn(
            "validation_type",
            lit("BUSINESS_RULE")
        )

        .withColumn(
            "validation_reason",
            lit("Invalid age (must be between 0 and 120)")
        )
    )


    logger.info("Business rule validation completed.")

    return invalid_records_df
      
