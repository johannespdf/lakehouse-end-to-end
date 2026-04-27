import sys
import logging
from pyspark.sql import SparkSession

# =====================================================
# Logging Configuration
# =====================================================
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


def main() -> None:
    """Backup Iceberg tables to HDFS dengan error handling."""
    spark = None
    try:
        logger.info("Starting backup_to_hdfs job...")
        spark = SparkSession.builder.appName("backup-iceberg-to-hdfs").getOrCreate()
        logger.info("✓ Spark session created")

        logger.info("Reading Iceberg table: lakehouse.gold.daily_sales...")
        df = spark.read.format("iceberg").load("lakehouse.gold.daily_sales")
        row_count = df.count()
        logger.info(f"✓ Iceberg table loaded: {row_count} rows")

        hdfs_path = "hdfs://namenode:9000/backup/gold/daily_sales"
        logger.info(f"Writing backup to {hdfs_path}...")
        df.write.mode("overwrite").parquet(hdfs_path)
        logger.info(f"✓ Backup completed to {hdfs_path}")

        logger.info("✓ SUCCESS: Backup job completed successfully")
        sys.exit(0)  # Explicit success exit code

    except Exception as e:
        logger.error(f"✗ ERROR in backup_to_hdfs: {e}", exc_info=True)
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
