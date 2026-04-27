import argparse
import json
import os
import random
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, date_trunc, expr, lit, sum as _sum


MINIO_BUCKET = os.getenv("MINIO_BUCKET", "lakehouse")

BRONZE_ORDERS = f"s3a://{MINIO_BUCKET}/bronze/orders"
BENCHMARK_ROOT = f"s3a://{MINIO_BUCKET}/benchmark"
FORMAT_CSV = f"{BENCHMARK_ROOT}/formats/orders_csv"
FORMAT_PARQUET = f"{BENCHMARK_ROOT}/formats/orders_parquet"
RESULT_PATH = f"s3a://{MINIO_BUCKET}/gold/benchmark/aqe_result"
SKEW_FACT_PATH = f"{BENCHMARK_ROOT}/rq2/skew_fact"
SKEW_DIM_PATH = f"{BENCHMARK_ROOT}/rq2/customer_dim"

DEFAULT_SILVER_TABLE = "lakehouse.silver.orders"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="AQE research benchmark runner.")
    parser.add_argument("--silver-table", default=DEFAULT_SILVER_TABLE)
    return parser.parse_args()


def build_spark() -> SparkSession:
    return SparkSession.builder.appName("aqe-research-benchmark").getOrCreate()


def set_aqe(spark: SparkSession, enabled: bool) -> None:
    value = "true" if enabled else "false"
    spark.conf.set("spark.sql.adaptive.enabled", value)
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", value)
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", value)
    spark.conf.set("spark.sql.adaptive.localShuffleReader.enabled", value)
    spark.conf.set("spark.sql.optimizer.dynamicPartitionPruning.enabled", value)


def run_query(label: str, df, aqe_enabled: bool) -> dict:
    started = time.perf_counter()
    rows = df.count()
    duration = time.perf_counter() - started
    plan = df._jdf.queryExecution().executedPlan().toString()

    lower_plan = plan.lower()
    return {
        "label": label,
        "aqe_enabled": aqe_enabled,
        "rows": rows,
        "duration_seconds": duration,
        "plan_contains_adaptive": "adaptive" in lower_plan,
        "plan_contains_dynamic_pruning": "dynamicpruning" in lower_plan,
        "plan_contains_skew": "skew" in lower_plan,
        "plan_contains_broadcast": "broadcast" in lower_plan,
        "plan": plan,
    }


def ensure_format_datasets(spark: SparkSession) -> bool:
    try:
        bronze = spark.read.parquet(BRONZE_ORDERS)
    except Exception as exc:
        # Upload-triggered pipeline belum tentu membuat sample bronze/orders.
        # Tetap jalankan benchmark yang tidak bergantung pada BRONZE_ORDERS.
        print(f"[WARN] Skip RQ3 (format comparison). Cannot read {BRONZE_ORDERS}: {exc}")
        return False

    bronze.write.mode("overwrite").option("header", "true").csv(FORMAT_CSV)
    bronze.write.mode("overwrite").parquet(FORMAT_PARQUET)

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.benchmark")
    bronze.writeTo("lakehouse.benchmark.orders_iceberg").using("iceberg").createOrReplace()
    return True


def compare_formats(spark: SparkSession) -> list[dict]:
    if not ensure_format_datasets(spark):
        return []

    results = []
    readers = {
        "csv": lambda: spark.read.option("header", "true").option("inferSchema", "true").csv(FORMAT_CSV),
        "parquet": lambda: spark.read.parquet(FORMAT_PARQUET),
        "iceberg": lambda: spark.table("lakehouse.benchmark.orders_iceberg"),
    }

    for aqe_enabled in (False, True):
        set_aqe(spark, aqe_enabled)
        for format_name, reader in readers.items():
            source = reader()
            query = (
                source.filter(col("status") == "PAID")
                .withColumn("event_day", date_trunc("day", col("event_time").cast("timestamp")))
                .groupBy("customer_id", "event_day")
                .agg(
                    count("*").alias("total_orders"),
                    _sum("amount").alias("total_amount"),
                )
            )
            results.append(run_query(f"rq3_{format_name}", query, aqe_enabled))

    return results


def prepare_skew_data(spark: SparkSession) -> None:
    random.seed(42)
    fact_rows = []
    dim_rows = []

    for customer_id in range(1, 201):
        region = "west" if customer_id <= 12 else "east"
        dim_rows.append((customer_id, region))

    for order_id in range(1, 40001):
        if order_id <= 30000:
            customer_id = random.randint(1, 12)
        else:
            customer_id = random.randint(13, 200)
        amount = float((order_id % 250) + 50)
        status = "PAID" if order_id % 7 else "PENDING"
        event_time = f"2025-01-{(order_id % 28) + 1:02d}T{order_id % 24:02d}:00:00"
        fact_rows.append((order_id, customer_id, amount, status, event_time))

    fact_df = spark.createDataFrame(
        fact_rows,
        ["order_id", "customer_id", "amount", "status", "event_time"],
    )
    dim_df = spark.createDataFrame(dim_rows, ["customer_id", "region"])

    fact_df.write.mode("overwrite").partitionBy("customer_id").parquet(SKEW_FACT_PATH)
    dim_df.write.mode("overwrite").parquet(SKEW_DIM_PATH)


def benchmark_skew_and_dpp(spark: SparkSession) -> list[dict]:
    results = []

    for aqe_enabled in (False, True):
        set_aqe(spark, aqe_enabled)
        fact = spark.read.parquet(SKEW_FACT_PATH)
        dim = spark.read.parquet(SKEW_DIM_PATH).filter(col("region") == lit("west"))

        join_df = (
            fact.join(dim, "customer_id")
            .filter(col("status") == "PAID")
            .groupBy("customer_id")
            .agg(
                count("*").alias("order_count"),
                _sum("amount").alias("total_amount"),
            )
        )
        results.append(run_query("rq2_skew_join_dpp", join_df, aqe_enabled))

    return results


def benchmark_pipeline_effect(spark: SparkSession, silver_table: str) -> list[dict]:
    results = []

    for aqe_enabled in (False, True):
        set_aqe(spark, aqe_enabled)
        silver = spark.read.format("iceberg").load(silver_table)
        if "status" in silver.columns:
            silver = silver.filter(col("status") == "PAID")
        if "event_day" not in silver.columns and "event_time" in silver.columns:
            silver = silver.withColumn(
                "event_day",
                date_trunc("day", col("event_time").cast("timestamp")),
            )
        gold_query = (
            silver.groupBy("customer_id", "event_day")
            .agg(
                count("*").alias("total_orders"),
                _sum("amount").alias("total_amount"),
            )
            .orderBy(col("total_amount").desc())
        )
        results.append(run_query("rq1_silver_iceberg_gold_query", gold_query, aqe_enabled))

    return results


def summarize(results: list[dict]) -> dict:
    summary = {}
    for result in results:
        key = result["label"]
        summary.setdefault(key, {})
        mode = "aqe_on" if result["aqe_enabled"] else "aqe_off"
        summary[key][mode] = result["duration_seconds"]

    for label, timings in summary.items():
        if "aqe_on" in timings and "aqe_off" in timings and timings["aqe_off"] > 0:
            timings["improvement_percent"] = (
                (timings["aqe_off"] - timings["aqe_on"]) / timings["aqe_off"]
            ) * 100.0
    return summary


def main() -> None:
    args = parse_args()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        prepare_skew_data(spark)

        rq1_results = benchmark_pipeline_effect(spark, args.silver_table)
        rq2_results = benchmark_skew_and_dpp(spark)
        rq3_results = compare_formats(spark)

        all_results = rq1_results + rq2_results + rq3_results
        payload = {
            "run_at": datetime.utcnow().isoformat(),
            "bucket": MINIO_BUCKET,
            "silver_table": args.silver_table,
            "research_questions": {
                "rq1": "Pengaruh AQE terhadap kinerja eksekusi kueri pada arsitektur data lakehouse berbasis Apache Spark.",
                "rq2": "Mekanisme optimasi AQE dalam menangani data skew, dynamic partition pruning, serta efisiensi join.",
                "rq3": "Perbandingan performa eksekusi dengan dan tanpa AQE pada format CSV, Parquet, dan Iceberg.",
            },
            "results": all_results,
            "summary": summarize(all_results),
        }

        spark.createDataFrame([(json.dumps(payload),)], ["metrics_json"]).write.mode("overwrite").text(
            RESULT_PATH
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
