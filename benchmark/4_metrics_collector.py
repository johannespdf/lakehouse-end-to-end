"""
Metrics Collection Utility for AQE Benchmarks.
Collects Spark metrics, query execution plans, and performance indicators.
"""

import json
import time
import logging
from dataclasses import dataclass, asdict, field
from typing import Dict, Any, Optional, List
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, DataFrame


logger = logging.getLogger(__name__)


@dataclass
class QueryMetrics:
    """Container for query execution metrics."""
    query_name: str
    aqe_enabled: bool
    format_type: str = "parquet"
    scenario: str = "default"
    
    # Execution metrics
    execution_time_ms: float = 0.0
    num_tasks: int = 0
    num_stages: int = 0
    num_partitions: int = 0
    
    # Resource metrics
    memory_peak_mb: float = 0.0
    memory_avg_mb: float = 0.0
    cpu_utilization_percent: float = 0.0
    
    # Shuffle metrics
    shuffle_records_read: int = 0
    shuffle_records_written: int = 0
    shuffle_bytes_read_mb: float = 0.0
    shuffle_bytes_written_mb: float = 0.0
    shuffle_spill_disk_mb: float = 0.0
    
    # Query optimization metrics
    num_joins: int = 0
    num_filters: int = 0
    num_aggregations: int = 0
    
    # Plan information
    physical_plan: str = ""
    execution_plan_xml: str = ""
    
    # Metadata
    timestamp: str = field(default_factory=lambda: datetime.utcnow().isoformat())
    notes: str = ""
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return asdict(self)
    
    def to_json(self) -> str:
        """Convert to JSON string."""
        return json.dumps(self.to_dict(), indent=2)


@dataclass
class BenchmarkResult:
    """Container for complete benchmark result."""
    benchmark_name: str
    benchmark_type: str  # "RQ1", "RQ2", "RQ3"
    query_metrics_list: List[QueryMetrics] = field(default_factory=list)
    
    # Configuration used
    spark_config: Dict[str, Any] = field(default_factory=dict)
    aqe_config: Dict[str, Any] = field(default_factory=dict)
    
    # Comparison metrics (if AQE ON vs OFF)
    aqe_improvement_percent: float = 0.0
    aqe_memory_reduction_percent: float = 0.0
    
    # Metadata
    start_time: str = field(default_factory=lambda: datetime.utcnow().isoformat())
    end_time: str = ""
    duration_minutes: float = 0.0
    
    def add_metrics(self, metrics: QueryMetrics) -> None:
        """Add query metrics to result."""
        self.query_metrics_list.append(metrics)
    
    def calculate_summary(self) -> Dict[str, Any]:
        """Calculate summary statistics."""
        if not self.query_metrics_list:
            return {}
        
        times = [m.execution_time_ms for m in self.query_metrics_list]
        memory_peaks = [m.memory_peak_mb for m in self.query_metrics_list]
        
        return {
            "num_queries": len(self.query_metrics_list),
            "avg_execution_time_ms": sum(times) / len(times),
            "min_execution_time_ms": min(times),
            "max_execution_time_ms": max(times),
            "avg_memory_peak_mb": sum(memory_peaks) / len(memory_peaks),
            "total_shuffle_bytes_mb": sum(m.shuffle_bytes_written_mb for m in self.query_metrics_list),
            "total_spill_disk_mb": sum(m.shuffle_spill_disk_mb for m in self.query_metrics_list),
        }
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return {
            "benchmark_name": self.benchmark_name,
            "benchmark_type": self.benchmark_type,
            "query_metrics": [m.to_dict() for m in self.query_metrics_list],
            "spark_config": self.spark_config,
            "aqe_config": self.aqe_config,
            "aqe_improvement_percent": self.aqe_improvement_percent,
            "aqe_memory_reduction_percent": self.aqe_memory_reduction_percent,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "duration_minutes": self.duration_minutes,
            "summary": self.calculate_summary(),
        }


class MetricsCollector:
    """Collects and manages benchmark metrics."""
    
    def __init__(self, output_dir: str = "logs/benchmark_results"):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        logger.info(f"Metrics collector initialized. Output: {self.output_dir}")
    
    def collect_query_metrics(
        self,
        spark: SparkSession,
        df: DataFrame,
        query_name: str,
        aqe_enabled: bool,
        format_type: str = "parquet",
        scenario: str = "default",
    ) -> QueryMetrics:
        """
        Collect metrics for a query execution.
        
        Args:
            spark: SparkSession
            df: DataFrame from query
            query_name: Name of query
            aqe_enabled: Whether AQE is enabled
            format_type: Data format (parquet, iceberg, csv)
            scenario: Scenario name
        
        Returns:
            QueryMetrics object
        """
        metrics = QueryMetrics(
            query_name=query_name,
            aqe_enabled=aqe_enabled,
            format_type=format_type,
            scenario=scenario,
        )
        
        # Execute query and measure time
        start_time = time.perf_counter()
        df.count()
        metrics.execution_time_ms = (time.perf_counter() - start_time) * 1000
        
        # Get execution plan
        try:
            execution_plan = df._jdf.queryExecution()
            metrics.physical_plan = str(execution_plan.executedPlan())
            metrics.execution_plan_xml = execution_plan.executedPlan().toString()
        except Exception as e:
            logger.warning(f"Failed to get execution plan: {e}")
        
        # Get Spark metrics
        try:
            metrics = self._extract_spark_metrics(spark, metrics)
        except Exception as e:
            logger.warning(f"Failed to extract Spark metrics: {e}")
        
        return metrics
    
    def _extract_spark_metrics(self, spark: SparkSession, metrics: QueryMetrics) -> QueryMetrics:
        """Extract metrics from Spark context."""
        try:
            context = spark.sparkContext
            status_tracker = context.statusTracker()
            
            # Get task metrics from last completed job
            if status_tracker.getExecutorInfos():
                executor_infos = status_tracker.getExecutorInfos()
                metrics.memory_peak_mb = max(
                    [info.totalMemory() / (1024 * 1024) for info in executor_infos],
                    default=0.0
                )
            
            # Get stage info
            stage_ids = status_tracker.getExecutorInfos()
            if stage_ids:
                metrics.num_stages = len(list(stage_ids))
        
        except Exception as e:
            logger.debug(f"Could not extract detailed metrics: {e}")
        
        return metrics
    
    def save_metrics(self, metrics: QueryMetrics, format_type: str = "json") -> Path:
        """
        Save individual query metrics to file.
        
        Args:
            metrics: QueryMetrics to save
            format_type: "json" or "csv"
        
        Returns:
            Path to saved file
        """
        filename = f"{metrics.query_name}_{int(time.time())}.{format_type}"
        filepath = self.output_dir / filename
        
        if format_type == "json":
            with open(filepath, "w") as f:
                json.dump(metrics.to_dict(), f, indent=2)
        else:
            logger.warning(f"Format {format_type} not yet supported")
        
        logger.info(f"Saved metrics to {filepath}")
        return filepath
    
    def save_benchmark_result(self, result: BenchmarkResult) -> Path:
        """
        Save complete benchmark result.
        
        Args:
            result: BenchmarkResult to save
        
        Returns:
            Path to saved file
        """
        filename = f"{result.benchmark_name}_{int(time.time())}.json"
        filepath = self.output_dir / filename
        
        with open(filepath, "w") as f:
            json.dump(result.to_dict(), f, indent=2)
        
        logger.info(f"Saved benchmark result to {filepath}")
        return filepath
    
    def compare_metrics(
        self,
        metrics_aqe_on: QueryMetrics,
        metrics_aqe_off: QueryMetrics,
    ) -> Dict[str, float]:
        """
        Compare metrics between AQE ON and AQE OFF.
        
        Returns:
            Dict with comparison metrics (improvement percentages)
        """
        return {
            "execution_time_improvement_percent": (
                (metrics_aqe_off.execution_time_ms - metrics_aqe_on.execution_time_ms)
                / metrics_aqe_off.execution_time_ms * 100
            ) if metrics_aqe_off.execution_time_ms > 0 else 0,
            "memory_reduction_percent": (
                (metrics_aqe_off.memory_peak_mb - metrics_aqe_on.memory_peak_mb)
                / metrics_aqe_off.memory_peak_mb * 100
            ) if metrics_aqe_off.memory_peak_mb > 0 else 0,
            "shuffle_reduction_percent": (
                (metrics_aqe_off.shuffle_bytes_written_mb - metrics_aqe_on.shuffle_bytes_written_mb)
                / metrics_aqe_off.shuffle_bytes_written_mb * 100
            ) if metrics_aqe_off.shuffle_bytes_written_mb > 0 else 0,
        }


def setup_metrics_logging() -> logging.Logger:
    """Setup logging for metrics collection."""
    logging.basicConfig(
        level=logging.INFO,
        format="[%(asctime)s] %(name)s - %(levelname)s - %(message)s"
    )
    return logging.getLogger(__name__)
