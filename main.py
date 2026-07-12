from src.spark_session import get_spark_session
from src.logger import configure_logger, get_logger

def main():
    """
    Entry point of the Retial Lakehouse ETL application.
    """
    spark = None

    configure_logger()
    logger = get_logger(__name__)


    try:
        spark = get_spark_session()

        logger.info("Application Started Successfully")

        # Future:
        # df = read_data(spark)
        # validated_df = validate(df)
        # transformed_df = transform(validated_df)
        # write_data(transformed_df)
    
    except Exception :
        logger.exception("Application execution failed")

    finally:
        if spark:
            spark.stop()
            logger.info("Spark Session Stopped")

if __name__ == "__main__":
    main()