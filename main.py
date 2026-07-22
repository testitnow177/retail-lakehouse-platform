# Standard Library
from datetime import date
from pyspark.sql.functions import (
    col,
    lit,
    collect_set,
    concat_ws,
    first,
)


# Local Application
from config.config import (
  PathConfig, DatasetConfig
)
from src.infrastructure.logger import (
    configure_logger,
    get_logger,
)
from src.infrastructure.spark_session import get_spark_session
from src.ingestion.reader import read_data
from src.writer.writer import write_data
from src.validation.validator import validate_file
from src.validation.schema_validator import validate_schema
from src.validation.data_quality_validator import (
    validate_required_columns,
    validate_duplicates,
    validate_business_rules,
)




configure_logger()
logger = get_logger(__name__)


def main():
    """
    Entry point of the Retial Lakehouse ETL application.
    """

    dataset_name = DatasetConfig.DATASET_NAME
    ingestion_date = date.today()

    spark = None  
    

    


    try:
        spark = get_spark_session()


        logger.info("Application Started Successfully")

        landing_file = (
            PathConfig.LANDING_PATH
            / f"{dataset_name}.csv"
        )

        # Validate input file before reading
        validate_file(
            file_path=str(landing_file)
            
        )



        bronze_output_path = (
            PathConfig.BRONZE_PATH
            / dataset_name
            / f"ingestion_date={ingestion_date}"
        )


        reject_output_path = (
            PathConfig.REJECT_PATH
            / dataset_name
            / f"ingestion_date={ingestion_date}"
        )



        # Read source data
        df = read_data(
            spark=spark,
            file_path=str(landing_file),
            file_format=DatasetConfig.FILE_FORMAT,
            header=True,
            inferSchema=True,
        )


        # Validate schema
        validate_schema(
            df=df,
            expected_columns=DatasetConfig.EXPECTED_COLUMNS,
        )

        # Validate required columns
        invalid_required_df = validate_required_columns(
            df=df,
            required_columns=DatasetConfig.REQUIRED_COLUMNS,
        )

        # Validate duplicate records
        invalid_duplicate_df = validate_duplicates(
            df=df,
            unique_columns=DatasetConfig.UNIQUE_COLUMNS,
        )

        # Validate business rule
        invalid_business_df = validate_business_rules(
            df=df
        )

        # Combined all invalid records
        all_invalid_df = (
            invalid_required_df
            .unionByName(invalid_duplicate_df)
            .unionByName(invalid_business_df)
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
                collect_set("validation_reason").alias("validation_reason")
            )        
        )
        # Convert validation arrays to strings
        reject_df = (
            reject_df
            .withColumn(
                "validation_type",
                concat_ws(", ", col("validation_type"))
            )
            .withColumn(
                "validation_reason",
                concat_ws(", ", col("validation_reason"))
            )
        )


        #Extract valid records
        valid_df = (
            df.join(
                reject_df.select("customer_id"),
                on="customer_id",
                how="left_anti",
            )
        )



        # Cache DataFrames
        valid_df.cache()
        reject_df.cache()


        #Pipeline metircs
        total_records = df.count()
        valid_records = valid_df.count()
        rejected_records = reject_df.count()


        logger.info("Total records processed: %s", total_records)
        logger.info("Valid records: %s", valid_records)
        logger.info("Rejected records: %s", rejected_records)



        # write valid records
        write_data(
            df=valid_df,
            output_path=str(bronze_output_path),
            file_format="parquet",
            mode="overwrite",

        )
        
        # Write rejected records
        write_data(
            df=reject_df,
            output_path=str(reject_output_path),
            file_format="parquet",
            mode="overwrite",
        )


        # Release cache
        valid_df.unpersist()
        reject_df.unpersist()



        logger.info(
            "Data ingestion completed successfully.")


    except Exception:
        logger.exception("Application execution failed.")

    finally:
        if spark:
            spark.stop()
            logger.info("Spark Session Stopped.")

if __name__=="__main__":
    main()













