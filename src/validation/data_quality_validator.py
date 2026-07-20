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





def validate_duplicates(
        df: DataFrame,
        unique_columns: list[str],
) -> None:


    logger.info(
        "Started duplication validation"
    )

    duplicate_df = (
        df.groupBy(unique_columns) \
                    .count() \
                    .filter(col("count")>1)

    )
    duplicate_count = duplicate_df.count()

    if duplicate_count > 0:
        
        duplicate_df.show(10, truncate = False)
        
        logger.error(
            "Found %d duplicate record(s) based on unique columns: %s",
            duplicate_count,
            unique_columns,
        )
                
        raise ValueError(
            f"Duplicate records found for unique columns: {unique_columns}. "
            f"Total duplicate groups: {duplicate_count}."
        )

    logger.info(
        "Duplicate validation passed"
        )
    





def validate_business_rules(
        df:DataFrame,

) -> None:
    
    logger.info(
        "Started business rule validation."
        )



    invalid_age_df = (
        df.filter(
            (col("age") < 0) | (col("age") > 120)
        )
    )

    invalid_age_count = invalid_age_df.count()

    

    if invalid_age_count > 0:

        invalid_age_df.show(10, truncate=False)

        logger.error(
        "Found %d record(s) with invalid age values.",
        invalid_age_count,
        )



        raise ValueError(
            f"Business rule validation failed. "   
            f"Found {invalid_age_count} record(s) with invalid age values."        
        )
    


    logger.info(
        "Business rule validation passed."
    )