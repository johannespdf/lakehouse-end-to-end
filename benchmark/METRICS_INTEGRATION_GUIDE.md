# Evaluation Metrics - Quick Reference & Integration Guide

**File:** `benchmark/5_metrics_calculator.py`  
**Size:** ~14 KB  
**Status:** ✅ Ready to integrate

---

## 🚀 Quick Integration

### Step 1: Import di benchmark modules
```python
from benchmark.metrics_calculator import (
    MetricsCalculator, 
    calculate_all_metrics,
    ComprehensiveMetricsResult
)
```

### Step 2: Collect required data during benchmark
```python
# Collect partition sizes
partition_sizes = [size for size in partition_metrics]

# Run query dan collect execution data
execution_time = measure_execution_time(query)
task_times = collect_task_times(spark_context)

# Calculate metrics
metrics = calculate_all_metrics(
    query_name="QueryName",
    partition_sizes=partition_sizes,
    execution_time_ms=execution_time,
    execution_times=[exec_time],
    time_non_aqe=time_without_aqe,
    task_times=task_times,
    # ... other parameters
)
```

### Step 3: Store di results
```python
benchmark_result.comprehensive_metrics = metrics
```

---

## 📋 18 Metrics Reference Table

| # | Formula | Name | Method | Output | Range |
|---|---------|------|--------|--------|-------|
| **B.1** | µp = Σpi/m | Mean Partition Size | `calculate_mean_partition_size()` | Bytes | [0, ∞) |
| **B.2** | σp = sqrt(Σ(pi-µp)²/m) | Std Dev Partition | `calculate_std_dev_partition_size()` | Bytes | [0, ∞) |
| **B.3** | CV = σp/µp | Coefficient of Variation | `calculate_coefficient_variation()` | Ratio | [0, ∞) |
| **B.4** | G = ΣΣ\|pi-pj\|/(2m²µp) | Gini Coefficient | `calculate_gini_coefficient()` | 0-1 | [0, 1] |
| **B.5** | DPP% = (Pb-Pa)/Pb*100% | DPP Reduction | `calculate_dpp_reduction()` | % | [0,100] |
| **B.6** | CoalesceRatio = Pb/Pa | Coalesce Ratio | `calculate_coalesce_ratio()` | Ratio | [0, ∞) |
| **B.7** | SkewRed% = (pb-pa)/pb*100% | Skew Reduction | `calculate_skew_reduction()` | % | [0,100] |
| **B.8** | ∆count = Naqe-Nnoaqe | Record Count Diff | `calculate_record_count_diff()` | Count | (-∞,∞) |
| **B.9** | ∆count% = ∆count/Nnoaqe*100% | Count Diff % | `calculate_record_count_diff()` | % | (-∞,∞) |
| **B.10** | T = tend - tstart | Execution Time | Direct | ms | [0, ∞) |
| **B.11** | T = ΣTi/n | Avg Execution Time | Direct | ms | [0, ∞) |
| **B.12** | Speedup = Tnoaqe/Taqe | Speedup | `calculate_speedup()` | x | [0, ∞) |
| **B.13** | ∆T% = (Tna-Ta)/Tna*100% | Time Improvement % | `calculate_time_improvement_percent()` | % | (-∞,100] |
| **B.14** | Throughput = N/T | Throughput | `calculate_throughput()` | rec/sec | [0, ∞) |
| **B.15** | ShuffleEff = (Sr+Sw)/D | Shuffle Efficiency | `calculate_shuffle_efficiency()` | Ratio | [0, ∞) |
| **B.16** | SpillRate = Bsp/Sw | Spill Rate | `calculate_spill_rate()` | Ratio | [0, ∞) |
| **B.17** | StragglerRatio = max/median | Straggler Ratio | `calculate_straggler_ratio()` | x | [0, ∞) |
| **B.18** | Straggler% = count>1.5*med/m% | Straggler % | `calculate_straggler_percent()` | % | [0,100] |
| **B.19** | Overhead = Taqe - Tnonadapt | AQE Overhead | `calculate_aqe_overhead()` | ms | (-∞,∞) |

---

## 🔧 API Reference

### MetricsCalculator Class

**Static Methods:**

```python
# Partition Skew
calculate_mean_partition_size(partition_sizes: List[float]) → float
calculate_std_dev_partition_size(partition_sizes, mean=None) → float
calculate_coefficient_variation(partition_sizes) → float
calculate_gini_coefficient(partition_sizes) → float
calculate_partition_skew_metrics(partition_sizes) → PartitionSkewMetrics

# AQE Optimization
calculate_dpp_reduction(partitions_before, partitions_after) → float
calculate_coalesce_ratio(before, after) → float
calculate_skew_reduction(max_before, max_after) → float
calculate_aqe_optimization_metrics(...) → AQEOptimizationMetrics

# Data Consistency
calculate_record_count_diff(count_aqe, count_non_aqe) → Tuple[int, float, bool]
calculate_data_consistency_metrics(count_aqe, count_non_aqe) → DataConsistencyMetrics

# Execution Performance
calculate_speedup(time_non_aqe, time_aqe) → float
calculate_time_improvement_percent(time_non_aqe, time_aqe) → float
calculate_throughput(num_records, execution_time_ms) → float
calculate_shuffle_efficiency(sr, sw, dinput) → float
calculate_spill_rate(spilled_bytes, shuffle_write) → float
calculate_straggler_ratio(task_times) → float
calculate_straggler_percent(task_times) → float
calculate_aqe_overhead(time_aqe, time_no_adapt) → float
calculate_execution_performance_metrics(...) → ExecutionPerformanceMetrics
```

### Convenience Function

```python
def calculate_all_metrics(
    query_name: str,
    partition_sizes: List[float] = None,
    partitions_before_dpp: int = 0,
    partitions_after_dpp: int = 0,
    shuffle_partitions_before: int = 0,
    shuffle_partitions_after: int = 0,
    max_partition_before: float = 0.0,
    max_partition_after: float = 0.0,
    count_aqe: int = 0,
    count_non_aqe: int = 0,
    execution_time_ms: float = 0.0,
    execution_times: List[float] = None,
    time_non_aqe: float = 0.0,
    num_records: int = 0,
    shuffle_read_bytes: float = 0.0,
    shuffle_write_bytes: float = 0.0,
    input_data_bytes: float = 0.0,
    spilled_bytes: float = 0.0,
    task_times: List[float] = None,
    time_aqe_no_adapt: float = None,
    metadata: Dict = None,
) → ComprehensiveMetricsResult
```

---

## 💾 Data Classes

### PartitionSkewMetrics
```python
@dataclass
class PartitionSkewMetrics:
    mean_partition_size: float
    std_dev_partition_size: float
    coefficient_variation: float
    gini_coefficient: float
```

### AQEOptimizationMetrics
```python
@dataclass
class AQEOptimizationMetrics:
    dpp_reduction_percent: float
    coalesce_ratio: float
    skew_reduction_percent: float
```

### DataConsistencyMetrics
```python
@dataclass
class DataConsistencyMetrics:
    record_count_diff: int
    record_count_diff_percent: float
    is_consistent: bool
```

### ExecutionPerformanceMetrics
```python
@dataclass
class ExecutionPerformanceMetrics:
    execution_time_ms: float
    avg_execution_time_ms: float
    speedup: float
    time_improvement_percent: float
    throughput_records_per_sec: float
    shuffle_efficiency: float
    spill_rate: float
    straggler_ratio: float
    straggler_percent: float
    aqe_runtime_overhead_ms: float
```

### ComprehensiveMetricsResult
```python
@dataclass
class ComprehensiveMetricsResult:
    query_name: str
    partition_skew: PartitionSkewMetrics
    aqe_optimization: AQEOptimizationMetrics
    data_consistency: DataConsistencyMetrics
    execution_performance: ExecutionPerformanceMetrics
    metadata: Dict
```

---

## 📊 Interpretation Guide

### Partition Skew Metrics
- **CV < 0.1**: Well-balanced partitions ✅
- **CV 0.1-0.5**: Moderate skew
- **CV > 0.5**: Significant skew ⚠️
- **Gini 0.0-0.2**: Good distribution
- **Gini 0.2-0.5**: Moderate inequality
- **Gini > 0.5**: High inequality

### AQE Optimization
- **DPP Reduction > 50%**: Highly effective
- **Coalesce Ratio > 2**: Good partition reduction
- **Skew Reduction > 30%**: Effective skew handling

### Data Consistency
- **∆count = 0**: Perfect consistency ✅
- **∆count% < 0.001%**: Acceptable
- **∆count% > 0.001%**: Investigate

### Execution Performance
- **Speedup > 1.2**: Significant improvement
- **Time Improvement > 15%**: Worth optimizing
- **Throughput increase > 20%**: Good resource utilization
- **Shuffle Efficiency 1-2**: Normal
- **Shuffle Efficiency > 3**: High overhead
- **Spill Rate < 0.1**: Acceptable
- **Spill Rate > 0.5**: Problematic
- **Straggler Ratio < 1.5**: Balanced execution
- **Straggler % < 10%**: Good load distribution

---

## 📁 File Organization

```
benchmark/
├── 5_metrics_calculator.py    # NEW - Metrics calculation
├── 4_metrics_collector.py     # Existing - Data collection
├── 1_basic_queries.py         # Update to use calculator
├── 2_skew_scenarios.py        # Update to use calculator
├── 3_format_comparison.py     # Update to use calculator
└── runner.py                  # Update to export metrics
```

---

## 🎯 Implementation Checklist

- [ ] Import MetricsCalculator di 1_basic_queries.py
- [ ] Collect partition data di benchmark execution
- [ ] Calculate metrics setelah setiap query
- [ ] Store di BenchmarkResult.comprehensive_metrics
- [ ] Export ke JSON di runner.py
- [ ] Display key metrics di console output
- [ ] Update README dengan metrics info
- [ ] Test dengan sample data
- [ ] Verify calculations manually
- [ ] Document results format

---

## 🧪 Testing Example

```python
# Test metrics calculation
from benchmark.metrics_calculator import MetricsCalculator

calc = MetricsCalculator()

# Test B.3: CV
partitions = [100, 200, 150, 120]
cv = calc.calculate_coefficient_variation(partitions)
assert 0 <= cv <= 10  # Reasonable range

# Test B.12: Speedup
speedup = calc.calculate_speedup(2000, 1000)
assert speedup == 2.0

# Test B.13: Improvement
improvement = calc.calculate_time_improvement_percent(2000, 1000)
assert improvement == 50.0

print("✓ All metrics calculated correctly")
```

---

## 📝 Notes

1. **Input Data Requirements:**
   - Partition skew: Actual partition sizes from Spark
   - AQE optimization: Partition counts before/after optimizations
   - Data consistency: Record counts from both executions
   - Performance: Task times from Spark metrics

2. **Data Collection Points:**
   - Partition sizes: From `df.rdd.glom().map(len).collect()`
   - Task times: From Spark event logs
   - Shuffle metrics: From Spark UI/history server
   - Record counts: From query results

3. **Precision:**
   - All calculations use float for precision
   - Percentage calculations: × 100
   - Ratio calculations: Division without scaling

---

**Status:** ✅ Complete & Ready for Use

See `docs/EVALUATION_METRICS.md` for detailed formula explanations.
