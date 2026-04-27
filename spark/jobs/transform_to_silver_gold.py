import sys
import logging
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_trunc, sum as _sum, count

# =====================================================
# Logging Configuration
# =====================================================
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

MINIO_BUCKET = os.getenv("MINIO_BUCKET", "lakehouse")


def build_spark() -> SparkSession:
    """Build Spark session dengan AQE enabled."""
    try:
        session = (
            SparkSession.builder
            .appName("transform-bronze-silver-gold")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.sql.adaptive.skewJoin.enabled", "true")
            .config("spark.sql.adaptive.localShuffleReader.enabled", "true")
            .getOrCreate()
        )
        logger.info("✓ Spark session created with AQE enabled")
        return session
    except Exception as e:
        logger.error(f"✗ Failed to create Spark session: {e}")
        raise


def main() -> None:
    """Main function dengan comprehensive error handling."""
    spark = None
    try:
        logger.info("Starting transform_to_silver_gold job...")
        spark = build_spark()

        logger.info("Creating namespaces...")
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
        logger.info("✓ Namespaces created")

        bronze_path = f"s3a://{MINIO_BUCKET}/bronze/orders"
        logger.info(f"Reading Bronze data from {bronze_path}...")
        bronze = spark.read.parquet(bronze_path)
        logger.info(f"✓ Bronze data loaded: {bronze.count()} rows")

        logger.info("Transforming to Silver layer...")
        silver = (
            bronze.filter(col("status") == "PAID")
            .dropDuplicates(["order_id"])
            .withColumn("event_day", date_trunc("day", col("event_time").cast("timestamp")))
        )
        silver_count = silver.count()
        logger.info(f"✓ Silver layer: {silver_count} rows (filtered PAID, deduplicated)")

        logger.info("Writing Silver table: lakehouse.silver.orders...")
        silver.writeTo("lakehouse.silver.orders").using("iceberg").tableProperty(
            "format-version", "2"
        ).createOrReplace()
        logger.info("✓ Silver table created")

        logger.info("Aggregating to Gold layer...")
        gold = (
            silver.groupBy("customer_id", "event_day")
            .agg(count("*").alias("total_orders"), _sum("amount").alias("total_amount"))
        )
        gold_count = gold.count()
        logger.info(f"✓ Gold layer: {gold_count} aggregated records")

        logger.info("Writing Gold table: lakehouse.gold.daily_sales...")
        gold.writeTo("lakehouse.gold.daily_sales").using("iceberg").tableProperty(
            "format-version", "2"
        ).createOrReplace()
        logger.info("✓ Gold table created")

        logger.info("✓ SUCCESS: Transform job completed successfully")
        sys.exit(0)  # Explicit success exit code

    except Exception as e:
        logger.error(f"✗ ERROR in transform_to_silver_gold: {e}", exc_info=True)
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
