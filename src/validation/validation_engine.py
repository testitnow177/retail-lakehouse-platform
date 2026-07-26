from pyspark.sql.functions import (
    col,
    concat_ws,
    collect_set,
    first,
)

from config.config import DatasetConfig
from src.validation.data_quality_validator import (
    validate_required_columns,
    validate_duplicates,
    validate_business_rules,
)
from src.infrastructure.logger import get_logger
from pyspark.sql import DataFrame



logger = get_logger(__name__)

def run_validation(
        df: DataFrame,
        )-> tuple[DataFrame, DataFrame]:

    """
    Run all validation checks and split records into
    valid and rejected DataFrames.

    Returns:
        tuple[DataFrame, DataFrame]:
            (valid_df, reject_df)
    """

    required_column_invalid_df = validate_required_columns(
        df=df,
        required_columns=DatasetConfig.REQUIRED_COLUMNS,
    )

    duplicate_invalid_df = validate_duplicates(
        df=df,
        unique_columns=DatasetConfig.UNIQUE_COLUMNS,
    )

    business_rule_invalid_df = validate_business_rules(df)

    all_invalid_df = (
        required_column_invalid_df
        .unionByName(duplicate_invalid_df)
        .unionByName(business_rule_invalid_df)
    )

    # Prepare reject records
    reject_df = (
        all_invalid_df
        .groupBy("customer_id")
        .agg(
            first("name").alias("name"),
            first("city").alias("city"),
            first("age").alias("age"),
            collect_set("validation_type").alias("validation_type"),
            collect_set("validation_reason").alias("validation_reason"),
        )
    )
    logger.info(
        "Invalid records before grouping: %s",
        all_invalid_df.count()
    )
    
    

    # Convert validation arrays to strings
    reject_df = (
        reject_df
        .withColumn(
            "validation_type",
            concat_ws(", ", col("validation_type")),
        )
        .withColumn(
            "validation_reason",
            concat_ws(", ", col("validation_reason")),
        )
    )

    # Extract valid records
    valid_df = (
        df.join(
            reject_df.select("customer_id"),
            on="customer_id",
            how="left_anti",
        )
    )

    return valid_df, reject_df
