import os
import time
import logging
import subprocess
import schedule

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

COMPOSE_PROJECT = os.environ.get("COMPOSE_PROJECT_NAME", "batch_processing")


def run_batch_pipeline():
    """Trigger the batch processing pipeline by restarting producer and processor containers."""
    logger.info("="*60)
    logger.info("SCHEDULED BATCH PROCESSING TRIGGERED")
    logger.info("="*60)

    try:
        ### Step 1: Restart Kafka Producer to re-ingest data
        logger.info("Step 1: Starting data ingestion (Kafka Producer)...")
        result = subprocess.run(
            ["docker", "restart", "kafka-producer"],
            capture_output=True, text=True, timeout=120
        )
        if result.returncode == 0:
            logger.info("Kafka Producer restarted successfully")
        else:
            logger.info(f"Kafka Producer restart output: {result.stderr}")

        ### Wait for ingestion to complete
        logger.info("Waiting for data ingestion to complete...")
        time.sleep(30)

        ### Step 2: Restart Spark Processor to process new data
        logger.info("Step 2: Starting batch processing (Spark Processor)...")
        result = subprocess.run(
            ["docker", "restart", "spark-processor"],
            capture_output=True, text=True, timeout=120
        )
        if result.returncode == 0:
            logger.info("Spark Processor restarted successfully")
        else:
            logger.info(f"Spark Processor restart output: {result.stderr}")

        logger.info("Batch pipeline execution triggered successfully")

    except subprocess.TimeoutExpired:
        logger.info("Batch pipeline command timed out")
    except Exception as e:
        logger.info(f"Batch pipeline execution failed: {e}")


def main():
    logger.info("Starting Batch Processing Scheduler")
    logger.info(f"Project: {COMPOSE_PROJECT}")

    ### Schedule batch processing to run every 6 hours (simulating quarterly processing)
    schedule.every(6).hours.do(run_batch_pipeline)

    ### Also schedule a daily summary log
    schedule.every(1).days.do(
        lambda: logger.info("Daily check: Scheduler is running normally")
    )

    logger.info("Scheduler configured:")
    logger.info("  - Batch processing: every 6 hours")
    logger.info("  - Health check: daily")
    logger.info("Scheduler is now running. Waiting for scheduled tasks...")

    while True:
        schedule.run_pending()
        time.sleep(60)


if __name__ == "__main__":
    main()
