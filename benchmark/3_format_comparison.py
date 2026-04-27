"""
RQ3: Format Comparison Benchmark
Compares performance across CSV, Parquet, and Iceberg formats
in a medallion (Bronze-Silver-Gold) architecture.

Research Questions:
How do different data formats (CSV, Parquet, Iceberg) affect query performance?
How does each format perform across the medallion layers?
What are the storage efficiency and query optimization differences?

Metrics:
- Read/Write performance per format
- Storage efficiency (compression ratio)
- Query optimization effectiveness
- ACID compliance & time-travel queries (Iceberg)
"""

import logging
import time
from typing import Dict, List, Tuple
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, date_trunc, sum as _sum, count, avg, max as _max

from config import BenchmarkConfig, DEFAULT_CONFIG
from benchmark_4_metrics_collector import MetricsCollector, BenchmarkResult, QueryMetrics


logger = logging.getLogger(__name__)


class FormatComparisonBenchmark:
    """Benchmark for format comparison (RQ3)."""
    
    def __init__(self, config: BenchmarkConfig = None):
        self.config = config or DEFAULT_CONFIG
        self.collector = MetricsCollector(self.config.output_dir)
        self.result = None
    
    def setup_spark(self, aqe_enabled: bool = True) -> SparkSession:
        """Setup Spark session with AQE enabled."""
        spark_conf = self.config.spark.get_spark_conf_dict()
        
        if aqe_enabled:
            spark_conf.update(self.config.aqe.get_config_dict())
        
        builder = SparkSession.builder.appName("rq3-format-comparison")
        for key, value in spark_conf.items():
            builder = builder.config(key, value)
        
        spark = builder.getOrCreate()
        logger.info("Spark session created for format comparison")
        return spark
    
    def generate_test_data(
        self,
        spark: SparkSession,
        num_rows: int = 100000,
        formats: List[str] = None,
    ) -> Dict[str, DataFrame]:
        """Generate test data in multiple formats."""
        if formats is None:
            formats = self.config.data.formats
        
        logger.info(f"Generating test data ({num_rows} rows, formats: {formats})...")
        
        # Create sample orders data
        data = [
            (i, f"cust_{i % 1000}", i * 100, "PAID" if i % 10 != 0 else "PENDING")
            for i in range(num_rows)
        ]
        
        df = spark.createDataFrame(data, ["order_id", "customer_id", "amount", "status"])
        
        saved_dfs = {}
        
        # Save in each format
        if "csv" in formats:
            df.write.mode("overwrite").csv(
                f"{self.config.data.bronze_path}/orders_csv",
                header=True
            )
            logger.info("✓ Saved as CSV")
        
        if "parquet" in formats:
            df.write.mode("overwrite").parquet(
                f"{self.config.data.bronze_path}/orders_parquet"
            )
            logger.info("✓ Saved as Parquet")
            saved_dfs["parquet"] = spark.read.parquet(
                f"{self.config.data.bronze_path}/orders_parquet"
            )
        
        if "iceberg" in formats:
            # Create Iceberg table
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
            df.writeTo("lakehouse.bronze.orders_iceberg").using("iceberg").createOrReplace()
            logger.info("✓ Saved as Iceberg")
            saved_dfs["iceberg"] = spark.table("lakehouse.bronze.orders_iceberg")
        
        return saved_dfs
    
    def bronze_layer_read(self, spark: SparkSession, format_type: str) -> DataFrame:
        """Read Bronze layer data in specified format."""
        if format_type == "csv":
            return spark.read.csv(
                f"{self.config.data.bronze_path}/orders_csv",
                header=True,
                inferSchema=True
            )
        elif format_type == "parquet":
            return spark.read.parquet(f"{self.config.data.bronze_path}/orders_parquet")
        elif format_type == "iceberg":
            return spark.table("lakehouse.bronze.orders_iceberg")
        else:
            raise ValueError(f"Unknown format: {format_type}")
    
    def silver_layer_transform(self, bronze_df: DataFrame, format_type: str) -> DataFrame:
        """Transform Bronze to Silver layer."""
        silver = (
            bronze_df
            .filter(col("status") == "PAID")
            .dropDuplicates(["order_id"])
            .withColumn("event_day", date_trunc("day", col("order_id")))
        )
        
        # Save Silver layer
        if format_type == "csv":
            silver.write.mode("overwrite").csv(
                f"{self.config.data.silver_path}/orders_silver_csv",
                header=True
            )
        elif format_type == "parquet":
            silver.write.mode("overwrite").parquet(
                f"{self.config.data.silver_path}/orders_silver_parquet"
            )
        elif format_type == "iceberg":
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
            silver.writeTo("lakehouse.silver.orders").using("iceberg").createOrReplace()
        
        return silver
    
    def gold_layer_aggregate(self, silver_df: DataFrame, format_type: str) -> DataFrame:
        """Aggregate Silver to Gold layer."""
        gold = (
            silver_df
            .groupBy("customer_id")
            .agg(
                count("*").alias("total_orders"),
                _sum("amount").alias("total_amount"),
                avg("amount").alias("avg_amount"),
            )
        )
        
        # Save Gold layer
        if format_type == "csv":
            gold.write.mode("overwrite").csv(
                f"{self.config.data.gold_path}/daily_sales_csv",
                header=True
            )
        elif format_type == "parquet":
            gold.write.mode("overwrite").parquet(
                f"{self.config.data.gold_path}/daily_sales_parquet"
            )
        elif format_type == "iceberg":
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
            gold.writeTo("lakehouse.gold.daily_sales").using("iceberg").createOrReplace()
        
        return gold
    
    def run_medallion_pipeline(
        self,
        spark: SparkSession,
        format_type: str,
    ) -> Tuple[QueryMetrics, QueryMetrics, QueryMetrics]:
        """Run complete medallion pipeline for format."""
        logger.info(f"\n--- {format_type.upper()} Format ---")
        
        # Bronze layer read
        logger.info(f"Reading Bronze layer ({format_type})...")
        bronze_df = self.bronze_layer_read(spark, format_type)
        
        bronze_metrics = self.collector.collect_query_metrics(
            spark=spark,
            df=bronze_df,
            query_name=f"bronze_{format_type}",
            aqe_enabled=True,
            format_type=format_type,
            scenario=f"medallion_{format_type}",
        )
        logger.info(f"  ✓ Bronze read: {bronze_metrics.execution_time_ms:.2f}ms")
        
        # Silver layer transformation
        logger.info(f"Transforming to Silver layer ({format_type})...")
        silver_df = self.silver_layer_transform(bronze_df, format_type)
        
        silver_metrics = self.collector.collect_query_metrics(
            spark=spark,
            df=silver_df,
            query_name=f"silver_{format_type}",
            aqe_enabled=True,
            format_type=format_type,
            scenario=f"medallion_{format_type}",
        )
        logger.info(f"  ✓ Silver transform: {silver_metrics.execution_time_ms:.2f}ms")
        
        # Gold layer aggregation
        logger.info(f"Aggregating to Gold layer ({format_type})...")
        gold_df = self.gold_layer_aggregate(silver_df, format_type)
        
        gold_metrics = self.collector.collect_query_metrics(
            spark=spark,
            df=gold_df,
            query_name=f"gold_{format_type}",
            aqe_enabled=True,
            format_type=format_type,
            scenario=f"medallion_{format_type}",
        )
        logger.info(f"  ✓ Gold aggregate: {gold_metrics.execution_time_ms:.2f}ms")
        
        return bronze_metrics, silver_metrics, gold_metrics
    
    def run_benchmark(self, formats: List[str] = None) -> BenchmarkResult:
        """Run complete RQ3 benchmark."""
        if formats is None:
            formats = ["parquet", "iceberg"]  # CSV may have issues with large datasets
        
        logger.info("=" * 70)
        logger.info("RQ3 BENCHMARK: Format Comparison")
        logger.info("=" * 70)
        
        start_time = time.time()
        
        self.result = BenchmarkResult(
            benchmark_name="RQ3-FormatComparison",
            benchmark_type="RQ3",
            spark_config=self.config.spark.get_spark_conf_dict(),
            aqe_config=self.config.aqe.get_config_dict(),
        )
        
        spark = self.setup_spark(aqe_enabled=True)
        
        # Generate test data in all formats
        self.generate_test_data(spark, num_rows=100000, formats=formats)
        
        # Run medallion pipeline for each format
        for format_type in formats:
            try:
                bronze_m, silver_m, gold_m = self.run_medallion_pipeline(spark, format_type)
                self.result.add_metrics(bronze_m)
                self.result.add_metrics(silver_m)
                self.result.add_metrics(gold_m)
            except Exception as e:
                logger.error(f"Error processing {format_type}: {e}")
                continue
        
        spark.stop()
        
        self.result.end_time = time.time()
        self.result.duration_minutes = (self.result.end_time - start_time) / 60
        
        # Calculate format comparison
        logger.info("\n--- FORMAT COMPARISON SUMMARY ---")
        for fmt in formats:
            fmt_metrics = [m for m in self.result.query_metrics_list if m.format_type == fmt]
            if fmt_metrics:
                avg_time = sum(m.execution_time_ms for m in fmt_metrics) / len(fmt_metrics)
                logger.info(f"{fmt.upper()}: avg {avg_time:.2f}ms across medallion layers")
        
        # Save results
        self.collector.save_benchmark_result(self.result)
        
        return self.result


def run_rq3(config: BenchmarkConfig = None, formats: List[str] = None) -> BenchmarkResult:
    """Run RQ3 benchmark."""
    benchmark = FormatComparisonBenchmark(config)
    return benchmark.run_benchmark(formats)


if __name__ == "__main__":
    result = run_rq3(formats=["parquet", "iceberg"])
    print(f"\n✓ RQ3 Benchmark completed in {result.duration_minutes:.2f} minutes")
