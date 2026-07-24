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
from src.validation.validation_engine import run_validation
from src.silver.silver_pipeline import run_silver_pipeline
from src.gold.gold_pipeline import run_gold_pipeline





configure_logger()
logger = get_logger(__name__)


def main():
    """
    Entry point of the Retail Lakehouse ETL application.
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


        silver_output_path = (
            PathConfig.SILVER_PATH
            / dataset_name
            / f"ingestion_date={ingestion_date}"
        )

        gold_output_path= (
            PathConfig.GOLD_PATH
            / "city_summary"
            /f"ingestion_date={ingestion_date}"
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

    

        total_records = df.count()


        # Run validation engine
        valid_df, reject_df = run_validation(df)

    


        #Pipeline metircs
       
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

        silver_df = run_silver_pipeline(valid_df)

        write_data(
        df=silver_df,
        output_path=str(silver_output_path),
        file_format="parquet",
        mode="overwrite",
         )

        gold_df = run_gold_pipeline(silver_df)
        
        write_data(
            df=gold_df,
            output_path=str(gold_output_path),
            file_format="parquet",
            mode="overwrite",
        )




        logger.info(
            "Data ingestion completed successfully.")


    except Exception:
        logger.exception("Application execution failed.")
        raise

    finally:
        if spark:
            spark.stop()
            logger.info("Spark Session Stopped.")

if __name__=="__main__":
    main()












