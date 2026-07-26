"""
Application Logging Module

Purpose: 
    Configure and procide centralized loggging for the application.


Responsibilities:
    - Configure application logging
    - Create console and file handlers
    -Return module-specific loggers


This module should NOT:
    -Contain business logic
    - Creat SparkSession
    -Read or write application data
"""


import logging

from config.config import LoggingConfig





def configure_logger() -> None:
    
    """
    Configure application logging.

    This function should be called only once during application startup.
    """


    formatter = logging.Formatter(LoggingConfig.LOG_FORMAT)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)


    file_handler = logging.FileHandler(
        LoggingConfig.LOG_FILE,
        encoding="utf-8",
        )

    
    file_handler.setFormatter(formatter)

    root_logger = logging.getLogger()

    if root_logger.handlers:
        return
    
    root_logger.setLevel(LoggingConfig.LOG_LEVEL)

    root_logger.addHandler(console_handler)
    root_logger.addHandler(file_handler)

def get_logger(name:str) -> logging.Logger:

    """
    Return a logger for the given module.
    """
    return logging.getLogger(name)