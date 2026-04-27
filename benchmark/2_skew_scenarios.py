"""
RQ2: Skew Scenarios & Dynamic Partition Pruning Benchmark
Tests the effectiveness of Skew Join Optimization (SJO) and DPP.

Research Questions:
How do Skew Join Optimization and Dynamic Partition Pruning handle data skew?
How do they stabilize computational load?

Key Tests:
1. Skew Join Optimization on naturally skewed data
2. Dynamic Partition Pruning on filtered queries
3. Join performance with heavy data skew (80-20, 90-10)
"""

import logging
import random
from typing import List, Tuple
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, rand, when, broadcast, sum as _sum, count, avg

from config import BenchmarkConfig, DEFAULT_CONFIG
from benchmark_4_metrics_collector import MetricsCollector, BenchmarkResult, QueryMetrics


logger = logging.getLogger(__name__)


class SkewScenarioBenchmark:
    """Benchmark for skew scenarios and DPP (RQ2)."""
    
    def __init__(self, config: BenchmarkConfig = None):
        self.config = config or DEFAULT_CONFIG
        self.collector = MetricsCollector(self.config.output_dir)
        self.result = None
    
    def setup_spark(self, aqe_enabled: bool) -> SparkSession:
        """Setup Spark session with AQE configuration."""
        spark_conf = self.config.spark.get_spark_conf_dict()
        
        if aqe_enabled:
            spark_conf.update(self.config.aqe.get_config_dict())
        else:
            spark_conf.update({
                "spark.sql.adaptive.enabled": "false",
                "spark.sql.adaptive.skewJoin.enabled": "false",
                "spark.sql.adaptive.dynamicPartitionPruning.enabled": "false",
            })
        
        builder = SparkSession.builder.appName(f"rq2-skew-scenarios-aqe-{aqe_enabled}")
        for key, value in spark_conf.items():
            builder = builder.config(key, value)
        
        spark = builder.getOrCreate()
        logger.info(f"Spark session created with AQE={'ON' if aqe_enabled else 'OFF'}")
        return spark
    
    def generate_skewed_data(
        self,
        spark: SparkSession,
        num_rows: int = 100000,
        skew_ratio: float = 0.8,
    ) -> Tuple[DataFrame, DataFrame]:
        """
        Generate datasets with controlled skew.
        
        Args:
            spark: SparkSession
            num_rows: Total number of rows
            skew_ratio: Skew distribution (e.g., 0.8 = 80% of data on 20% of keys)
        
        Returns:
            (orders_df, customers_df) with skewed distribution
        """
        logger.info(f"Generating skewed data (ratio={skew_ratio}, rows={num_rows})...")
        
        # Generate orders with skewed customer_id distribution
        orders_data = []
        num_skewed_customers = max(1, int(100 * (1 - skew_ratio)))
        
        for i in range(num_rows):
            # Skew: 80% of data on 20% of customers
            if random.random() < skew_ratio:
                customer_id = random.randint(1, num_skewed_customers)
            else:
                customer_id = random.randint(num_skewed_customers + 1, 1000)
            
            orders_data.append((
                i,  # order_id
                customer_id,
                random.randint(10, 1000),  # amount
                random.choice(["PAID", "PENDING", "CANCELLED"]),  # status
            ))
        
        orders_df = spark.createDataFrame(
            orders_data,
            ["order_id", "customer_id", "amount", "status"]
        )
        
        # Generate customers data (smaller, less skewed)
        customers_data = [(i, f"cust_{i}", f"email_{i}@example.com") for i in range(1, 1001)]
        customers_df = spark.createDataFrame(
            customers_data,
            ["cust_id", "cust_name", "email"]
        )
        
        # Save to storage
        orders_df.write.mode("overwrite").parquet(
            f"{self.config.data.benchmark_path}/skew_orders"
        )
        customers_df.write.mode("overwrite").parquet(
            f"{self.config.data.benchmark_path}/customers"
        )
        
        logger.info(f"Saved orders: {orders_df.count()} rows (skew={skew_ratio})")
        logger.info(f"Saved customers: {customers_df.count()} rows")
        
        return orders_df, customers_df
    
    def query_skew_join(self, spark: SparkSession) -> DataFrame:
        """
        Join query that triggers Skew Join Optimization.
        Tests handling of skewed customer_id distribution.
        """
        orders = spark.read.parquet(f"{self.config.data.benchmark_path}/skew_orders")
        customers = spark.read.parquet(f"{self.config.data.benchmark_path}/customers")
        
        # Join on skewed key
        return (
            orders
            .join(customers, orders.customer_id == customers.cust_id, "inner")
            .select("order_id", "cust_name", "amount", "status")
        )
    
    def query_skew_join_with_filter(self, spark: SparkSession) -> DataFrame:
        """
        Join with filter - tests combination of SJO and DPP.
        """
        orders = spark.read.parquet(f"{self.config.data.benchmark_path}/skew_orders")
        customers = spark.read.parquet(f"{self.config.data.benchmark_path}/customers")
        
        return (
            orders
            .filter(col("status") == "PAID")  # Filter before join (DPP)
            .join(customers, orders.customer_id == customers.cust_id, "inner")  # SJO
            .select("order_id", "cust_name", "amount")
        )
    
    def query_heavy_skew_aggregation(self, spark: SparkSession) -> DataFrame:
        """
        Aggregation on heavily skewed data.
        Tests Coalesce Partitions feature.
        """
        orders = spark.read.parquet(f"{self.config.data.benchmark_path}/skew_orders")
        
        return (
            orders
            .filter(col("status") == "PAID")
            .groupBy("customer_id")
            .agg(
                count("*").alias("num_orders"),
                _sum("amount").alias("total_amount"),
                avg("amount").alias("avg_amount"),
            )
        )
    
    def query_broadcast_join(self, spark: SparkSession) -> DataFrame:
        """
        Broadcast join query (for comparison).
        Shows difference between broadcast and SJO.
        """
        orders = spark.read.parquet(f"{self.config.data.benchmark_path}/skew_orders")
        customers = spark.read.parquet(f"{self.config.data.benchmark_path}/customers")
        
        return (
            orders
            .join(broadcast(customers), orders.customer_id == customers.cust_id, "inner")
            .select("order_id", "cust_name", "amount", "status")
        )
    
    def run_query_with_metrics(
        self,
        spark: SparkSession,
        query_func,
        query_name: str,
        aqe_enabled: bool,
        skew_ratio: float = 0.8,
    ) -> QueryMetrics:
        """Run query and collect metrics."""
        logger.info(f"Running {query_name} (AQE={'ON' if aqe_enabled else 'OFF'}, skew={skew_ratio})...")
        
        try:
            df = query_func(spark)
            metrics = self.collector.collect_query_metrics(
                spark=spark,
                df=df,
                query_name=query_name,
                aqe_enabled=aqe_enabled,
                format_type="parquet",
                scenario=f"skew_{skew_ratio}",
            )
            
            logger.info(
                f"  ✓ {query_name}: {metrics.execution_time_ms:.2f}ms, "
                f"Shuffle: {metrics.shuffle_bytes_written_mb:.1f}MB"
            )
            return metrics
        
        except Exception as e:
            logger.error(f"  ✗ Error running {query_name}: {e}")
            raise
    
    def run_benchmark(self) -> BenchmarkResult:
        """Run complete RQ2 benchmark."""
        logger.info("=" * 70)
        logger.info("RQ2 BENCHMARK: Skew Scenarios & Dynamic Partition Pruning")
        logger.info("=" * 70)
        
        import time
        start_time = time.time()
        
        self.result = BenchmarkResult(
            benchmark_name="RQ2-SkewScenarios",
            benchmark_type="RQ2",
            spark_config=self.config.spark.get_spark_conf_dict(),
            aqe_config=self.config.aqe.get_config_dict(),
        )
        
        # Define queries and skew ratios to test
        queries = [
            (self.query_skew_join, "SkewJoin"),
            (self.query_skew_join_with_filter, "SkewJoinWithFilter"),
            (self.query_heavy_skew_aggregation, "HeavySkewAgg"),
        ]
        
        skew_ratios = [0.8, 0.9]  # 80-20 and 90-10 skew
        
        # Run with AQE OFF
        logger.info("\n--- RUN 1: AQE DISABLED ---")
        spark_off = self.setup_spark(aqe_enabled=False)
        
        for skew_ratio in skew_ratios:
            logger.info(f"\nTesting with {skew_ratio} skew ratio...")
            self.generate_skewed_data(spark_off, num_rows=100000, skew_ratio=skew_ratio)
            
            for query_func, query_name in queries:
                metrics = self.run_query_with_metrics(
                    spark_off, query_func, query_name, False, skew_ratio
                )
                self.result.add_metrics(metrics)
        
        spark_off.stop()
        
        # Run with AQE ON
        logger.info("\n--- RUN 2: AQE ENABLED ---")
        spark_on = self.setup_spark(aqe_enabled=True)
        
        for skew_ratio in skew_ratios:
            logger.info(f"\nTesting with {skew_ratio} skew ratio...")
            self.generate_skewed_data(spark_on, num_rows=100000, skew_ratio=skew_ratio)
            
            for query_func, query_name in queries:
                metrics = self.run_query_with_metrics(
                    spark_on, query_func, query_name, True, skew_ratio
                )
                self.result.add_metrics(metrics)
        
        spark_on.stop()
        
        # Calculate improvements
        metrics_off = [m for m in self.result.query_metrics_list if not m.aqe_enabled]
        metrics_on = [m for m in self.result.query_metrics_list if m.aqe_enabled]
        
        if metrics_off and metrics_on:
            avg_time_off = sum(m.execution_time_ms for m in metrics_off) / len(metrics_off)
            avg_time_on = sum(m.execution_time_ms for m in metrics_on) / len(metrics_on)
            
            self.result.aqe_improvement_percent = (
                (avg_time_off - avg_time_on) / avg_time_off * 100
            ) if avg_time_off > 0 else 0
        
        self.result.end_time = time.time()
        self.result.duration_minutes = (self.result.end_time - start_time) / 60
        
        logger.info("\n--- RESULTS ---")
        logger.info(f"AQE Improvement: {self.result.aqe_improvement_percent:.2f}%")
        
        # Save results
        self.collector.save_benchmark_result(self.result)
        
        return self.result


def run_rq2(config: BenchmarkConfig = None) -> BenchmarkResult:
    """Run RQ2 benchmark."""
    benchmark = SkewScenarioBenchmark(config)
    return benchmark.run_benchmark()


if __name__ == "__main__":
    result = run_rq2()
    print(f"\n✓ RQ2 Benchmark completed in {result.duration_minutes:.2f} minutes")
