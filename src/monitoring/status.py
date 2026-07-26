from enum import Enum

class PipelineStatus(Enum):
    """
    Repersents the lifecycle states of an ETL pipeline.
    """

    NOT_STARTED = "NOT_STARTED"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    STOPPED = "STOPPED"