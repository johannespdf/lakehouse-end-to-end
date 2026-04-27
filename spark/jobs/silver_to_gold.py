import argparse
import logging
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, date_trunc, sum as _sum


logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("silver-to-gold")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.adaptive.localShuffleReader.enabled", "true")
        .getOrCreate()
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Transform Iceberg Silver table to Gold aggregation.")
    parser.add_argument("--silver-table", default="lakehouse.silver.orders")
    parser.add_argument("--gold-table", default="lakehouse.gold.daily_sales")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        logger.info(f"Reading Silver table: {args.silver_table} ...")
        silver = spark.read.format("iceberg").load(args.silver_table)

        required = {"customer_id", "amount", "event_time"}
        missing = sorted(required - set(silver.columns))
        if missing:
            raise RuntimeError(
                f"Kolom wajib tidak ada di {args.silver_table}: {', '.join(missing)}. "
                "Pastikan file upload punya schema orders (customer_id, amount, event_time, status)."
            )

        if "status" in silver.columns:
            silver = silver.filter(col("status") == "PAID")

        gold = (
            silver.withColumn("event_day", date_trunc("day", col("event_time").cast("timestamp")))
            .groupBy("customer_id", "event_day")
            .agg(
                count("*").alias("total_orders"),
                _sum("amount").alias("total_amount"),
            )
        )

        spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
        logger.info(f"Writing Gold table: {args.gold_table} ...")
        gold.writeTo(args.gold_table).using("iceberg").tableProperty("format-version", "2").createOrReplace()

        logger.info("✓ SUCCESS: silver_to_gold completed")
        sys.exit(0)
    except Exception as exc:
        logger.error(f"✗ ERROR in silver_to_gold: {exc}", exc_info=True)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

