# Standard Library
from datetime import date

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

        # Read
        df = read_data(
            spark=spark,
            file_path=str(landing_file),
            file_format=DatasetConfig.FILE_FORMAT,
            header=True,
            inferSchema=True,
        )

        validate_schema(
            df=df,
            expected_columns=DatasetConfig.EXPECTED_COLUMNS,
        )

        validate_required_columns(
            df=df,
            required_columns=DatasetConfig.REQUIRED_COLUMNS,
        )


        validate_duplicates(
            df=df,
            unique_columns=DatasetConfig.UNIQUE_COLUMNS,
        )


        validate_business_rules(
            df=df
        )
        df.show()

        # write
        write_data(
            df=df,
            output_path=str(bronze_output_path),
            file_format="parquet",
            mode="overwrite",

        )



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













