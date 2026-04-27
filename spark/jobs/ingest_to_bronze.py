import argparse
import sys
import logging
from datetime import datetime

from pyspark.sql import SparkSession

# =====================================================
# Logging Configuration
# =====================================================
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


def build_spark(app_name: str) -> SparkSession:
    """Build Spark session dengan error handling."""
    try:
        session = SparkSession.builder.appName(app_name).getOrCreate()
        logger.info(f"✓ Spark session created: {app_name}")
        return session
    except Exception as e:
        logger.error(f"✗ Failed to create Spark session: {e}")
        raise


def main() -> None:
    """Main function dengan comprehensive error handling."""
    spark = None
    try:
        parser = argparse.ArgumentParser()
        parser.add_argument("--output", default="s3a://lakehouse/bronze/orders")
        args = parser.parse_args()
        
        logger.info(f"Starting ingest_to_bronze job...")
        logger.info(f"Output path: {args.output}")

        spark = build_spark("ingest-to-bronze")

        sample = [
            (1, "c001", "2025-01-01T10:00:00", 120.0, "PAID"),
            (2, "c001", "2025-01-01T11:15:00", 80.0, "PAID"),
            (3, "c002", "2025-01-01T12:00:00", 75.5, "PAID"),
            (4, "c003", "2025-01-02T08:30:00", 305.0, "PAID"),
            (5, "c004", "2025-01-02T09:10:00", 44.0, "CANCELLED"),
        ]

        logger.info("Creating DataFrame from sample data...")
        df = spark.createDataFrame(sample, ["order_id", "customer_id", "event_time", "amount", "status"])
        df = df.withColumn("ingested_at", df.event_time)
        
        logger.info(f"DataFrame created with {df.count()} rows")

        logger.info(f"Writing data to {args.output}...")
        df.write.mode("overwrite").parquet(args.output)

        logger.info(f"✓ SUCCESS: Bronze data written to {args.output}")
        sys.exit(0)  # Explicit success exit code

    except Exception as e:
        logger.error(f"✗ ERROR in ingest_to_bronze: {e}", exc_info=True)
        sys.exit(1)  # Explicit failure exit code
    
    finally:
        if spark:
            try:
                logger.info("Closing Spark session...")
                spark.stop()
                logger.info("✓ Spark session closed")
            except Exception as e:
                logger.error(f"Error closing Spark session: {e}")


if __name__ == "__main__":
    main()
