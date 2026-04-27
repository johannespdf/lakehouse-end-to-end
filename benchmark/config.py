"""
Configuration for AQE Benchmark Suite.
Contains all settings for RQ1, RQ2, and RQ3 benchmarks.
"""

import json
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import List, Dict, Any
from datetime import datetime


@dataclass
class SparkConfig:
    """Spark configuration for benchmarks."""
    app_name: str = "aqe-benchmark"
    master: str = "local[*]"  # Change to spark://master:7077 for cluster mode
    
    # Core Spark settings
    driver_memory: str = "4g"
    executor_memory: str = "4g"
    executor_cores: int = 4
    num_executors: int = 1
    
    # Shuffle settings
    shuffle_partitions: int = 200
    
    # S3/MinIO settings
    s3_endpoint: str = "http://minio:9000"
    s3_access_key: str = "minioadmin"
    s3_secret_key: str = "minioadmin"
    s3_path_style: bool = True
    
    # Iceberg catalog
    warehouse_path: str = "s3a://lakehouse/warehouse"
    catalog_name: str = "lakehouse"
    
    def get_spark_conf_dict(self) -> Dict[str, str]:
        """Generate Spark configuration dictionary."""
        return {
            "spark.driver.memory": self.driver_memory,
            "spark.executor.memory": self.executor_memory,
            "spark.executor.cores": str(self.executor_cores),
            "spark.sql.shuffle.partitions": str(self.shuffle_partitions),
            # MinIO/S3 configs
            "spark.hadoop.fs.s3a.endpoint": self.s3_endpoint,
            "spark.hadoop.fs.s3a.access.key": self.s3_access_key,
            "spark.hadoop.fs.s3a.secret.key": self.s3_secret_key,
            "spark.hadoop.fs.s3a.path.style.access": str(self.s3_path_style).lower(),
            # Iceberg configs
            "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.lakehouse.type": "hadoop",
            "spark.sql.catalog.lakehouse.warehouse": self.warehouse_path,
            # Iceberg extensions
            "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        }


@dataclass
class AQEConfig:
    """AQE-specific configuration."""
    # Enable/disable AQE features
    aqe_enabled: bool = True
    coalesce_partitions: bool = True
    skew_join_enabled: bool = True
    dynamic_partition_pruning: bool = True
    local_shuffle_reader: bool = True
    
    # Tuning parameters
    skew_join_threshold_bytes: int = 268435456  # 256MB
    skew_partition_factor: float = 10.0  # 10x larger than median
    
    def get_config_dict(self) -> Dict[str, str]:
        """Generate AQE configuration dictionary."""
        return {
            "spark.sql.adaptive.enabled": str(self.aqe_enabled).lower(),
            "spark.sql.adaptive.coalescePartitions.enabled": str(self.coalesce_partitions).lower(),
            "spark.sql.adaptive.skewJoin.enabled": str(self.skew_join_enabled).lower(),
            "spark.sql.adaptive.dynamicPartitionPruning.enabled": str(self.dynamic_partition_pruning).lower(),
            "spark.sql.adaptive.localShuffleReader.enabled": str(self.local_shuffle_reader).lower(),
            "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": str(self.skew_join_threshold_bytes),
            "spark.sql.adaptive.skewJoin.skewedPartitionFactor": str(self.skew_partition_factor),
        }


@dataclass
class DataConfig:
    """Data configuration for benchmarks."""
    # Dataset paths
    bronze_path: str = "s3a://lakehouse/bronze"
    silver_path: str = "s3a://lakehouse/silver"
    gold_path: str = "s3a://lakehouse/gold"
    benchmark_path: str = "s3a://lakehouse/benchmark"
    
    # Data sizes (in MB)
    small_dataset_mb: int = 100
    medium_dataset_mb: int = 500
    large_dataset_mb: int = 1000
    
    # Format types
    formats: List[str] = None
    
    # Skew distribution ratios
    skew_ratios: List[float] = None  # e.g., [0.9, 0.1] for 90-10 skew
    
    def __post_init__(self):
        if self.formats is None:
            self.formats = ["parquet", "iceberg"]  # Add CSV later
        if self.skew_ratios is None:
            self.skew_ratios = [0.8, 0.2]  # Default 80-20 skew


@dataclass
class BenchmarkConfig:
    """Main benchmark configuration."""
    spark: SparkConfig = None
    aqe: AQEConfig = None
    data: DataConfig = None
    
    # Output settings
    output_dir: str = "logs/benchmark_results"
    report_dir: str = "reports"
    
    # Benchmark settings
    num_runs: int = 3  # Number of runs per benchmark
    warmup_runs: int = 1  # Warmup runs before actual benchmark
    timeout_minutes: int = 30
    
    # Enable/disable specific benchmarks
    run_rq1: bool = True
    run_rq2: bool = True
    run_rq3: bool = True
    
    def __post_init__(self):
        if self.spark is None:
            self.spark = SparkConfig()
        if self.aqe is None:
            self.aqe = AQEConfig()
        if self.data is None:
            self.data = DataConfig()
    
    def save_to_file(self, filepath: str) -> None:
        """Save configuration to JSON file."""
        config_dict = {
            "spark": asdict(self.spark),
            "aqe": asdict(self.aqe),
            "data": asdict(self.data),
            "output_dir": self.output_dir,
            "report_dir": self.report_dir,
            "num_runs": self.num_runs,
            "warmup_runs": self.warmup_runs,
            "timeout_minutes": self.timeout_minutes,
            "run_rq1": self.run_rq1,
            "run_rq2": self.run_rq2,
            "run_rq3": self.run_rq3,
            "timestamp": datetime.utcnow().isoformat(),
        }
        Path(filepath).parent.mkdir(parents=True, exist_ok=True)
        with open(filepath, "w") as f:
            json.dump(config_dict, f, indent=2)
    
    @staticmethod
    def load_from_file(filepath: str) -> "BenchmarkConfig":
        """Load configuration from JSON file."""
        with open(filepath, "r") as f:
            config_dict = json.load(f)
        
        config = BenchmarkConfig(
            spark=SparkConfig(**config_dict["spark"]),
            aqe=AQEConfig(**config_dict["aqe"]),
            data=DataConfig(**config_dict["data"]),
            output_dir=config_dict["output_dir"],
            report_dir=config_dict["report_dir"],
            num_runs=config_dict["num_runs"],
            warmup_runs=config_dict["warmup_runs"],
            timeout_minutes=config_dict["timeout_minutes"],
            run_rq1=config_dict.get("run_rq1", True),
            run_rq2=config_dict.get("run_rq2", True),
            run_rq3=config_dict.get("run_rq3", True),
        )
        return config


# Preset configurations for different scenarios

def get_development_config() -> BenchmarkConfig:
    """Configuration for development/testing with small datasets."""
    config = BenchmarkConfig()
    config.spark.master = "local[4]"
    config.spark.executor_memory = "2g"
    config.data.small_dataset_mb = 10
    config.data.medium_dataset_mb = 50
    config.num_runs = 2
    config.warmup_runs = 1
    return config


def get_production_config() -> BenchmarkConfig:
    """Configuration for production benchmarking with larger datasets."""
    config = BenchmarkConfig()
    config.spark.master = "spark://spark-master:7077"
    config.spark.num_executors = 4
    config.data.small_dataset_mb = 100
    config.data.medium_dataset_mb = 500
    config.data.large_dataset_mb = 2000
    config.num_runs = 5
    config.warmup_runs = 2
    return config


def get_minimal_config() -> BenchmarkConfig:
    """Minimal configuration for quick testing."""
    config = BenchmarkConfig()
    config.spark.master = "local[2]"
    config.spark.driver_memory = "2g"
    config.spark.executor_memory = "1g"
    config.data.small_dataset_mb = 5
    config.data.medium_dataset_mb = 20
    config.num_runs = 1
    config.warmup_runs = 0
    return config


# Default configuration
DEFAULT_CONFIG = get_development_config()
