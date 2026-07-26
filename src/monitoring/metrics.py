from datetime import datetime

from src.monitoring.status import PipelineStatus
from src.infrastructure.logger import get_logger

logger = get_logger(__name__)


class PipelineMetrics:
    """
    Collects and reports metrics for a single pipeline execution.
    """

    def __init__(self, pipeline_name: str):

        self.pipeline_name = pipeline_name

        self.status = PipelineStatus.NOT_STARTED
        
        self.run_id = None

        self.start_time = None
        self.end_time = None
        self.execution_time = None

        

        self.source_records = 0
        self.valid_records = 0
        self.rejected_records = 0

        self.bronze_records = 0
        self.silver_records = 0
        self.gold_records = 0


    def start(self) -> None:
        """
        Starts pipeline execution and initializes runtime metadata

        """

        if self.status != PipelineStatus.NOT_STARTED:
            raise RuntimeError(
                "Pipeline has already been started."
            )
        
        self.start_time = datetime.now()
        self.status = PipelineStatus.RUNNING

        self.run_id = self.start_time.strftime("%Y%m%d_%H%M%S")

        logger.info(
            "Pipeline '%s'  started. Run Id: %s",
            self.pipeline_name,
            self.run_id,
            )




    def finish(
    self,
    status: PipelineStatus,
    ) -> None:
        """
        Finalizes the pipeline execution and records runtime metrics.

        Args:
            status (PipelineStatus): Final status of the pipeline.
        """


        if self.status != PipelineStatus.RUNNING:
            raise RuntimeError(
                "Pipeline must be in RUNNING state before calling finish()."
            )


        self.end_time = datetime.now()

        self.execution_time = self.end_time - self.start_time

        self.status = status
        self.log_summary()


    def log_summary(self) -> None:
        """
        Logs a structured summary of the pipeline execution.
        """

        logger.info("=" * 60)
        logger.info("Pipeline Summary")
        logger.info("=" * 60)

        logger.info("Pipeline Name      : %s", self.pipeline_name)
        logger.info("Run ID             : %s", self.run_id)
        logger.info("Status             : %s", self.status.value)

        logger.info("")
        logger.info("Runtime Information")
        logger.info("-" * 60)

        logger.info(
            "Start Time         : %s",
            self.start_time.strftime("%Y-%m-%d %H:%M:%S"),
        )

        logger.info(
            "End Time           : %s",
            self.end_time.strftime("%Y-%m-%d %H:%M:%S"),
        )

        logger.info(
            "Execution Time     : %.2f seconds",
            self.execution_time.total_seconds(),
        )

        logger.info("")
        logger.info("Record Metrics")
        logger.info("-" * 60)

        logger.info(
            "Source Records     : %d",
            self.source_records,
        )

        logger.info(
            "Valid Records      : %d",
            self.valid_records,
        )

        logger.info(
            "Rejected Records   : %d",
            self.rejected_records,
        )

        logger.info("")
        logger.info("Output Metrics")
        logger.info("-" * 60)

        logger.info(
            "Bronze Records     : %d",
            self.bronze_records,
        )

        logger.info(
            "Silver Records     : %d",
            self.silver_records,
        )

        logger.info(
            "Gold Records       : %d",
            self.gold_records,
        )

        logger.info("=" * 60)