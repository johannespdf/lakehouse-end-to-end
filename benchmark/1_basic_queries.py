"""
RQ1: Basic Query Performance Benchmark
Analyzes the effect of AQE on simple and complex queries.

Research Question:
How does Adaptive Query Execution (AQE) influence query execution performance
in a lakehouse architecture based on Apache Spark?

Metrics: Execution time, memory consumption, CPU usage, I/O throughput
"""

import logging
import time
from typing import List, Tuple
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, date_trunc, sum as _sum, count, avg, max as _max

from config import BenchmarkConfig, DEFAULT_CONFIG
from benchmark_4_metrics_collector import MetricsCollector, BenchmarkResult, QueryMetrics


logger = logging.getLogger(__name__)


class BasicQueryBenchmark:
    """Benchmark for basic query performance (RQ1)."""
    
    def __init__(self, config: BenchmarkConfig = None):
        self.config = config or DEFAULT_CONFIG
        self.collector = MetricsCollector(self.config.output_dir)
        self.result = None
    
    def setup_spark(self, aqe_enabled: bool) -> SparkSession:
        """Setup Spark session with specified AQE configuration."""
        spark_conf = self.config.spark.get_spark_conf_dict()
        
        if aqe_enabled:
            spark_conf.update(self.config.aqe.get_config_dict())
        else:
            # Disable all AQE features
            spark_conf.update({
                "spark.sql.adaptive.enabled": "false",
                "spark.sql.adaptive.coalescePartitions.enabled": "false",
                "spark.sql.adaptive.skewJoin.enabled": "false",
                "spark.sql.adaptive.dynamicPartitionPruning.enabled": "false",
            })
        
        builder = SparkSession.builder.appName(f"rq1-basic-queries-aqe-{aqe_enabled}")
        for key, value in spark_conf.items():
            builder = builder.config(key, value)
        
        spark = builder.getOrCreate()
        logger.info(f"Spark session created with AQE={'ON' if aqe_enabled else 'OFF'}")
        return spark
    
    def generate_test_data(self, spark: SparkSession, num_rows: int = 100000) -> None:
        """Generate test data in MinIO."""
        logger.info(f"Generating test data ({num_rows} rows)...")
        
        # Create sample orders data
        data = [
            (i, f"cust_{i % 1000}", i * 100, "PAID" if i % 10 != 0 else "PENDING")
            for i in range(num_rows)
        ]
        
        df = spark.createDataFrame(data, ["order_id", "customer_id", "amount", "status"])
        
        # Save as Parquet (Bronze layer)
        df.write.mode("overwrite").parquet(f"{self.config.data.bronze_path}/orders")
        logger.info(f"Test data saved to {self.config.data.bronze_path}/orders")
    
    def query_simple_filter(self, spark: SparkSession) -> DataFrame:
        """Q1: Simple filtering query."""
        return spark.read.parquet(
            f"{self.config.data.bronze_path}/orders"
        ).filter(col("status") == "PAID")
    
    def query_group_by(self, spark: SparkSession) -> DataFrame:
        """Q2: Simple group by and aggregation."""
        orders = spark.read.parquet(f"{self.config.data.bronze_path}/orders")
        return orders.groupBy("customer_id").agg(
            count("*").alias("total_orders"),
            _sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount"),
        )
    
    def query_filter_and_group(self, spark: SparkSession) -> DataFrame:
        """Q3: Filter then group by."""
        orders = spark.read.parquet(f"{self.config.data.bronze_path}/orders")
        return (
            orders
            .filter(col("status") == "PAID")
            .groupBy("customer_id")
            .agg(
                count("*").alias("paid_orders"),
                _sum("amount").alias("paid_amount"),
            )
        )
    
    def query_multiple_aggregations(self, spark: SparkSession) -> DataFrame:
        """Q4: Multiple aggregations on same data."""
        orders = spark.read.parquet(f"{self.config.data.bronze_path}/orders")
        return orders.agg(
            count("*").alias("total_records"),
            _sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount"),
            _max("amount").alias("max_amount"),
            count(col("customer_id")).alias("num_customers"),
        )
    
    def run_query_with_metrics(
        self,
        spark: SparkSession,
        query_func,
        query_name: str,
        aqe_enabled: bool,
    ) -> QueryMetrics:
        """Run query and collect metrics."""
        logger.info(f"Running {query_name} (AQE={'ON' if aqe_enabled else 'OFF'})...")
        
        try:
            df = query_func(spark)
            metrics = self.collector.collect_query_metrics(
                spark=spark,
                df=df,
                query_name=query_name,
                aqe_enabled=aqe_enabled,
                format_type="parquet",
                scenario="basic_queries",
            )
            
            logger.info(
                f"  ✓ {query_name}: {metrics.execution_time_ms:.2f}ms, "
                f"Memory: {metrics.memory_peak_mb:.1f}MB"
            )
            return metrics
        
        except Exception as e:
            logger.error(f"  ✗ Error running {query_name}: {e}")
            raise
    
    def run_benchmark(self) -> BenchmarkResult:
        """Run complete RQ1 benchmark."""
        logger.info("=" * 70)
        logger.info("RQ1 BENCHMARK: Basic Query Performance")
        logger.info("=" * 70)
        
        start_time = time.time()
        
        # Prepare result container
        self.result = BenchmarkResult(
            benchmark_name="RQ1-BasicQueries",
            benchmark_type="RQ1",
            spark_config=self.config.spark.get_spark_conf_dict(),
            aqe_config=self.config.aqe.get_config_dict(),
        )
        
        # Define queries to test
        queries = [
            (self.query_simple_filter, "Q1_SimpleFilter"),
            (self.query_group_by, "Q2_GroupBy"),
            (self.query_filter_and_group, "Q3_FilterAndGroup"),
            (self.query_multiple_aggregations, "Q4_MultipleAggregations"),
        ]
        
        # Run with AQE OFF
        logger.info("\n--- RUN 1: AQE DISABLED ---")
        spark_off = self.setup_spark(aqe_enabled=False)
        
        # Generate test data
        self.generate_test_data(spark_off)
        
        # Run warmup
        for query_func, query_name in queries[:1]:
            self.run_query_with_metrics(spark_off, query_func, f"{query_name}_warmup", False)
        
        # Run actual benchmark
        metrics_off: List[QueryMetrics] = []
        for query_func, query_name in queries:
            metrics = self.run_query_with_metrics(spark_off, query_func, query_name, False)
            metrics_off.append(metrics)
            self.result.add_metrics(metrics)
        
        spark_off.stop()
        
        # Run with AQE ON
        logger.info("\n--- RUN 2: AQE ENABLED ---")
        spark_on = self.setup_spark(aqe_enabled=True)
        
        # Run warmup
        for query_func, query_name in queries[:1]:
            self.run_query_with_metrics(spark_on, query_func, f"{query_name}_warmup", True)
        
        # Run actual benchmark
        metrics_on: List[QueryMetrics] = []
        for query_func, query_name in queries:
            metrics = self.run_query_with_metrics(spark_on, query_func, query_name, True)
            metrics_on.append(metrics)
            self.result.add_metrics(metrics)
        
        spark_on.stop()
        
        # Calculate improvements
        if metrics_off and metrics_on:
            avg_time_off = sum(m.execution_time_ms for m in metrics_off) / len(metrics_off)
            avg_time_on = sum(m.execution_time_ms for m in metrics_on) / len(metrics_on)
            
            avg_mem_off = sum(m.memory_peak_mb for m in metrics_off) / len(metrics_off)
            avg_mem_on = sum(m.memory_peak_mb for m in metrics_on) / len(metrics_on)
            
            self.result.aqe_improvement_percent = (
                (avg_time_off - avg_time_on) / avg_time_off * 100
            ) if avg_time_off > 0 else 0
            
            self.result.aqe_memory_reduction_percent = (
                (avg_mem_off - avg_mem_on) / avg_mem_off * 100
            ) if avg_mem_off > 0 else 0
        
        self.result.end_time = time.time()
        self.result.duration_minutes = (self.result.end_time - start_time) / 60
        
        logger.info("\n--- RESULTS ---")
        logger.info(f"AQE Improvement: {self.result.aqe_improvement_percent:.2f}%")
        logger.info(f"Memory Reduction: {self.result.aqe_memory_reduction_percent:.2f}%")
        
        # Save results
        self.collector.save_benchmark_result(self.result)
        
        return self.result


def run_rq1(config: BenchmarkConfig = None) -> BenchmarkResult:
    """Run RQ1 benchmark."""
    benchmark = BasicQueryBenchmark(config)
    return benchmark.run_benchmark()


if __name__ == "__main__":
    result = run_rq1()
    print(f"\n✓ RQ1 Benchmark completed in {result.duration_minutes:.2f} minutes")
