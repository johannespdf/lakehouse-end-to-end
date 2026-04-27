# Benchmark Suite untuk AQE Research

## Tujuan
Menjalankan comprehensive performance tests untuk mengukur pengaruh AQE pada:
1. **RQ1:** Performa eksekusi kueri dengan/tanpa AQE
2. **RQ2:** Skew Join Optimization dan DPP effectiveness
3. **RQ3:** Format comparison (CSV, Parquet, Iceberg)

## Struktur

```
benchmark/
├── __init__.py                   # Package initialization
├── config.py                     # Configuration management
├── runner.py                     # Main orchestrator
├── 1_basic_queries.py            # RQ1: Basic query performance
├── 2_skew_scenarios.py           # RQ2: Skew scenarios & DPP
├── 3_format_comparison.py        # RQ3: Format comparison
├── 4_metrics_collector.py        # Metrics collection utility
└── README.md
```

## File Overview

### config.py
Konfigurasi utama untuk semua benchmarks:
- `SparkConfig` - Spark session settings
- `AQEConfig` - AQE feature configuration
- `DataConfig` - Data paths dan format
- `BenchmarkConfig` - Main configuration container
- Preset configs: `dev`, `prod`, `minimal`

### 4_metrics_collector.py
Utility untuk mengumpulkan metrics:
- `QueryMetrics` - Container untuk query metrics
- `BenchmarkResult` - Container untuk complete benchmark
- `MetricsCollector` - Collect dan save metrics

### 1_basic_queries.py (RQ1)
Test pengaruh AQE pada simple queries:
- Simple filter queries
- Group by aggregations
- Complex filter + group queries
- Multiple aggregations
- Metrics: execution time, memory, CPU usage

### 2_skew_scenarios.py (RQ2)
Test efektivitas Skew Join Optimization & DPP:
- Generate data dengan controlled skew (80-20, 90-10)
- Test skew join performance
- Test DPP dengan filtered queries
- Test coalesce partitions
- Test broadcast vs. skew join optimization

### 3_format_comparison.py (RQ3)
Test format comparison dalam medallion architecture:
- Formats tested: Parquet, Iceberg (CSV optional)
- Medallion layers: Bronze → Silver → Gold
- Metrics: read/write performance, storage efficiency, query optimization
- ACID compliance (Iceberg)

### runner.py
Main orchestrator dengan CLI interface

## Cara Menjalankan

### Installation
```bash
cd d:\lakehouse-local
# Pastikan PySpark sudah terinstall
pip install pyspark
```

### Basic Usage
```bash
# Run all benchmarks
python benchmark/runner.py --all

# Run specific RQ
python benchmark/runner.py --rq1
python benchmark/runner.py --rq2
python benchmark/runner.py --rq3

# Run dengan configuration preset
python benchmark/runner.py --all --config prod
python benchmark/runner.py --rq1 --config minimal

# Verbose logging
python benchmark/runner.py --all --verbose

# Custom output directories
python benchmark/runner.py --all --output logs/my_results --report-dir reports/my_reports
```

### Configuration Presets
1. **dev** (default) - Development/testing
   - Local[4] cluster, 2g executor memory
   - Small datasets (10-50 MB)
   - 2 runs, 1 warmup

2. **prod** - Production benchmarking
   - Spark cluster (spark://master:7077)
   - Multiple executors (4)
   - Large datasets (100-2000 MB)
   - 5 runs, 2 warmup

3. **minimal** - Quick testing
   - Local[2] cluster, 1g executor memory
   - Tiny datasets (5-20 MB)
   - 1 run, 0 warmup

## Output

### Benchmark Results
Hasil disimpan di `logs/benchmark_results/`:
- `rq1_*.json` - RQ1 metrics
- `rq2_*.json` - RQ2 metrics
- `rq3_*.json` - RQ3 metrics

### Reports
Analysis reports disimpan di `reports/`:
- `summary_report.json` - Overall summary
- Berisi AQE improvement percentages
- Detailed metrics per query

## Metrics Dikumpulkan

### Execution Metrics
- Execution time (ms)
- Number of tasks & stages
- Number of partitions

### Resource Metrics
- Memory peak (MB)
- Memory average (MB)
- CPU utilization (%)

### Shuffle Metrics
- Records read/written
- Bytes read/written (MB)
- Spill disk (MB)

### Query Optimization
- Number of joins, filters, aggregations
- Physical execution plan
- AQE features applied

## Contoh Output

```
================================================================================
RQ1 BENCHMARK: Basic Query Performance
================================================================================

--- RUN 1: AQE DISABLED ---
Running Q1_SimpleFilter (AQE=OFF)...
  ✓ Q1_SimpleFilter: 1234.56ms, Memory: 512.0MB
Running Q2_GroupBy (AQE=OFF)...
  ✓ Q2_GroupBy: 2345.67ms, Memory: 768.0MB
...

--- RUN 2: AQE ENABLED ---
Running Q1_SimpleFilter (AQE=ON)...
  ✓ Q1_SimpleFilter: 890.12ms, Memory: 256.0MB
Running Q2_GroupBy (AQE=ON)...
  ✓ Q2_GroupBy: 1567.89ms, Memory: 512.0MB
...

--- RESULTS ---
AQE Improvement: 28.45%
Memory Reduction: 35.21%
```

## Troubleshooting

### MinIO Connection Issues
Pastikan MinIO service running:
```bash
# Check docker
docker ps | grep minio
```

### Out of Memory
Tuning di `config.py`:
```python
config.spark.driver_memory = "8g"
config.spark.executor_memory = "8g"
```

### Slow Benchmarks
Gunakan minimal config:
```bash
python benchmark/runner.py --rq1 --config minimal
```

## Next Steps

1. Run benchmark suite
2. Collect hasil di `logs/benchmark_results/`
3. Analyze metrics menggunakan scripts
4. Generate visualization & reports
5. Document findings untuk research paper

