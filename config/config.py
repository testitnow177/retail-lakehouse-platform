"""
Project Configuration

Purpose
    Store all application configuration in one place.


Responsibilities:

        -Application configuration
        -Project path
        -Spark configuration
        -Logging configuration

        
This module should NOT contains:
    -Business logic
    -SparkSession creation
    -Data processing

"""

from pathlib import Path


# -------------------------------------
# Project Root
# ------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent


# ---------------------------------
# Application configuration
# -------------------------------------

class AppConfig:
    APP_NAME = "Retail Lakehouse ETL Platform"
    APP_VERSION = "1.0.0"


# ----------------------------------------
# Project Paths
# ----------------------------------------

class PathConfig:
    DATA_DIR = PROJECT_ROOT / "data"


    LANDING_PATH = DATA_DIR / "landing"
    BRONZE_PATH = DATA_DIR / "bronze"
    SILVER_PATH = DATA_DIR / "silver"
    GOLD_PATH = DATA_DIR / "gold"
    REJECT_PATH = DATA_DIR / "reject"


    LOG_DIR = PROJECT_ROOT / "logs"



# --------------------------------------------------------
# Spark configuration
# -------------------------------------------------------


class SparkConfig:
    MASTER = "local[*]"

    SHUFFLE_PARTITIONS = 200



# ------------------------------------------------------
# Logging Configuration
# -----------------------------------------------------------


class LoggingConfig:
    LOG_LEVEL = "INFO"
    LOG_FILE = PathConfig.LOG_DIR / "retail_lakehouse.log"
    LOG_FORMAT = (
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )



#------------------------------------------------------------------
# Dataset configuration
#-------------------------------------------------------------------

class DatasetConfig:
    DATASET_NAME = "customers"

    FILE_FORMAT = "csv"





#-------------------------------------------------------------------
# Dataset configuration
#-------------------------------------------------------------------

class DatasetConfig:
    DATASET_NAME = "customers"
    FILE_FORMAT = "csv"

    EXPECTED_COLUMNS = [
        "customer_id",
        "name",
        "city",
        "age",
    ]

    REQUIRED_COLUMNS = [
        "customer_id",
        "name"
    ]

    UNIQUE_COLUMNS = [
        "customer_id",
    ]