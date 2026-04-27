





# Evaluation Metrics Implementation Guide

**Comprehensive evaluation framework implementing 18 research formulas for AQE performance analysis.**

---

## 📊 Overview

File: `5_metrics_calculator.py` (12 KB)

Implementasi lengkap dari 18 formula evaluasi penelitian yang diorganisir ke dalam 4 kategori:

| Kategori | Rumus | Tujuan |
|----------|-------|--------|
| **Partition Skew** | B.1-B.4 | Analisis distribusi data |
| **AQE Optimization** | B.5-B.7 | Efektivitas optimasi |
| **Data Consistency** | B.8-B.9 | Verifikasi integritas |
| **Execution Performance** | B.10-B.19 | Performa eksekusi |

---

## 🔢 Metrics Detail

### A. PARTITION SKEW ANALYSIS (B.1-B.4)

**Tujuan:** Mengukur seberapa merata data terdistribusi di partisi.

#### B.1: Mean Partition Size (µp)
```
µp = (1/m) * Σ pi
```
- **Input:** List ukuran partisi
- **Output:** Rata-rata ukuran partisi (bytes)
- **Interpretasi:** Baseline untuk membandingkan skew
- **Method:** `calculate_mean_partition_size(partition_sizes)`

**Contoh:**
```python
partitions = [100, 200, 150, 120]  # bytes
mean = calculator.calculate_mean_partition_size(partitions)
# Output: 142.5 bytes
```

---

#### B.2: Standard Deviation (σp)
```
σp = sqrt((1/m) * Σ (pi - µp)²)
```
- **Input:** Ukuran partisi, mean
- **Output:** Standar deviasi
- **Interpretasi:** Variasi ukuran partisi
- **Method:** `calculate_std_dev_partition_size(partition_sizes, mean=None)`

**Contoh:**
```python
std_dev = calculator.calculate_std_dev_partition_size(partitions)
# Output: 39.05 bytes (menunjukkan variasi)
```

---

#### B.3: Coefficient of Variation (CV)
```
CV = σp / µp
```
- **Input:** Standar deviasi, mean
- **Output:** Ratio (dimensionless)
- **Interpretasi:** 
  - CV < 0.1 = balanced distribution
  - CV > 0.5 = highly skewed
- **Method:** `calculate_coefficient_variation(partition_sizes)`

**Contoh:**
```python
cv = calculator.calculate_coefficient_variation(partitions)
# Output: 0.274 (27.4% variation - moderate skew)
```

---

#### B.4: Gini Coefficient (G)
```
G = (Σ Σ |pi - pj|) / (2 * m² * µp)
```
- **Input:** Ukuran partisi
- **Output:** Nilai 0-1
- **Interpretasi:**
  - 0 = perfect equality (no skew)
  - 1 = perfect inequality (extreme skew)
- **Method:** `calculate_gini_coefficient(partition_sizes)`

**Contoh:**
```python
gini = calculator.calculate_gini_coefficient(partitions)
# Output: 0.182 (18.2% inequality index)
```

---

### B. AQE OPTIMIZATION METRICS (B.5-B.7)

**Tujuan:** Mengukur efektivitas fitur optimasi AQE.

#### B.5: Dynamic Partition Pruning (DPP) Reduction
```
DPP_Reduction = (Pbefore - Pafter) / Pbefore * 100%
```
- **Input:** Jumlah partisi sebelum/sesudah DPP
- **Output:** Pengurangan (%)
- **Interpretasi:** 
  - 0% = DPP tidak berfungsi
  - >50% = sangat efektif
- **Method:** `calculate_dpp_reduction(partitions_before, partitions_after)`

**Contoh:**
```python
dpp_reduction = calculator.calculate_dpp_reduction(1000, 300)
# Output: 70.0% (DPP mengeliminasi 70% partisi)
```

---

#### B.6: Coalesce Ratio
```
CoalesceRatio = Pshuffle,initial / Pshuffle,final
```
- **Input:** Partisi shuffle sebelum/sesudah coalesce
- **Output:** Ratio
- **Interpretasi:**
  - > 1 = partisi dikurangi (baik)
  - = 1 = tidak ada perubahan
- **Method:** `calculate_coalesce_ratio(partitions_before, partitions_after)`

**Contoh:**
```python
ratio = calculator.calculate_coalesce_ratio(200, 50)
# Output: 4.0 (200 shuffle partisi dikurangi menjadi 50)
```

---

#### B.7: Skew Join Reduction
```
SkewReduction = (p_before_max - p_after_max) / p_before_max * 100%
```
- **Input:** Max partition size sebelum/sesudah
- **Output:** Pengurangan (%)
- **Interpretasi:** Seberapa banyak skew dihilangkan
- **Method:** `calculate_skew_reduction(max_before, max_after)`

**Contoh:**
```python
skew_reduction = calculator.calculate_skew_reduction(1000, 400)
# Output: 60.0% (max partition dikurangi 60%)
```

---

### C. DATA CONSISTENCY METRICS (B.8-B.9)

**Tujuan:** Memastikan hasil identik antara AQE dan non-AQE execution.

#### B.8: Record Count Difference (∆count)
```
∆count = NAQE - Nnon-AQE
```
- **Input:** Record count dengan AQE vs tanpa
- **Output:** Perbedaan count (integer)
- **Interpretasi:**
  - 0 = sempurna konsisten
  - ≠ 0 = mungkin bug
- **Method:** Part dari `calculate_record_count_diff()`

**Contoh:**
```python
diff, diff_pct, is_consistent = calculator.calculate_record_count_diff(1000, 1000)
# Output: (0, 0.0%, True) - konsisten
```

---

#### B.9: Record Count Difference Percentage (∆count%)
```
∆count% = (NAQE - Nnon-AQE) / Nnon-AQE * 100%
```
- **Input:** Record counts
- **Output:** Perbedaan (%)
- **Interpretasi:**
  - 0% = sempurna
  - > 0.001% = alert
- **Method:** Part dari `calculate_record_count_diff()`

**Contoh:**
```python
diff, diff_pct, is_consistent = calculator.calculate_record_count_diff(1005, 1000)
# Output: (5, 0.5%, False) - ada perbedaan 0.5%
```

---

### D. EXECUTION PERFORMANCE METRICS (B.10-B.19)

**Tujuan:** Mengukur performa eksekusi secara komprehensif.

#### B.10-B.11: Execution Time (T)
```
T = tend - tstart
T = (1/n) * Σ Ti  (average dari multiple runs)
```
- **Input:** Waktu mulai/selesai atau list execution times
- **Output:** Waktu eksekusi (ms)
- **Method:** Calculation langsung, stored di metrics

**Contoh:**
```python
exec_times = [1234, 1245, 1240]  # 3 runs
avg_time = sum(exec_times) / len(exec_times)
# Output: 1239.67 ms average
```

---

#### B.12: Speedup
```
Speedup = Tnon-AQE / TAQE
```
- **Input:** Execution time tanpa AQE vs dengan AQE
- **Output:** Ratio
- **Interpretasi:**
  - = 1 = tidak ada perbedaan
  - > 1 = AQE lebih cepat
  - < 1 = AQE lebih lambat (overhead)
- **Method:** `calculate_speedup(time_non_aqe, time_aqe)`

**Contoh:**
```python
speedup = calculator.calculate_speedup(2000, 1200)
# Output: 1.667x (AQE 1.67x lebih cepat)
```

---

#### B.13: Percentage Time Improvement (∆T%)
```
∆T(%) = (Tnon-AQE - TAQE) / Tnon-AQE * 100%
```
- **Input:** Execution times
- **Output:** Improvement (%)
- **Interpretasi:**
  - > 0 = improvement
  - < 0 = regression
- **Method:** `calculate_time_improvement_percent()`

**Contoh:**
```python
improvement = calculator.calculate_time_improvement_percent(2000, 1200)
# Output: 40.0% (40% improvement dengan AQE)
```

---

#### B.14: Throughput
```
Throughput = Nrecords / T
```
- **Input:** Number of records, execution time
- **Output:** Records per second
- **Interpretasi:** Semakin tinggi semakin baik
- **Method:** `calculate_throughput(num_records, execution_time_ms)`

**Contoh:**
```python
throughput = calculator.calculate_throughput(1000000, 5000)
# Output: 200000 records/sec
```

---

#### B.15: Shuffle Efficiency
```
ShuffleEff = (Sread + Swrite) / Dinput
```
- **Input:** Shuffle read/write bytes, input data size
- **Output:** Ratio
- **Interpretasi:**
  - < 1 = efisien
  - > 2 = shuffle overhead signifikan
- **Method:** `calculate_shuffle_efficiency()`

**Contoh:**
```python
# Input: 100MB, shuffle read: 80MB, write: 80MB
efficiency = calculator.calculate_shuffle_efficiency(80e6, 80e6, 100e6)
# Output: 1.6 (shuffle 1.6x input size)
```

---

#### B.16: Spill Rate
```
SpillRate = Bspilled / Swrite
```
- **Input:** Spilled bytes, shuffle write bytes
- **Output:** Ratio (0-1+)
- **Interpretasi:**
  - 0 = no spill (best)
  - > 1 = more spill than shuffle write (bad)
- **Method:** `calculate_spill_rate(spilled_bytes, shuffle_write_bytes)`

**Contoh:**
```python
spill_rate = calculator.calculate_spill_rate(20e6, 80e6)
# Output: 0.25 (25% dari shuffle write di-spill)
```

---

#### B.17: Straggler Ratio
```
StragglerRatio = max(ti) / median(ti)
```
- **Input:** List task execution times
- **Output:** Ratio
- **Interpretasi:**
  - 1 = perfect balance
  - 1.5 = some stragglers
  - > 2 = severe stragglers
- **Method:** `calculate_straggler_ratio(task_times)`

**Contoh:**
```python
task_times = [100, 105, 108, 110, 500]  # ms
ratio = calculator.calculate_straggler_ratio(task_times)
# Output: 4.76 (task tercepat vs terslow)
```

---

#### B.18: Straggler Task Percentage
```
Straggler% = count(ti > 1.5*median(ti)) / m * 100%
```
- **Input:** List task times
- **Output:** Percentage (0-100%)
- **Interpretasi:** Berapa % tasks yang outlier
- **Method:** `calculate_straggler_percent(task_times)`

**Contoh:**
```python
straggler_pct = calculator.calculate_straggler_percent(task_times)
# Output: 20.0% (1 dari 5 tasks adalah straggler)
```

---

#### B.19: AQE Runtime Overhead
```
TAQE_overhead = TAQE - TAQE_noAdapt
```
- **Input:** Execution time AQE vs AQE without adaptation
- **Output:** Overhead (ms)
- **Interpretasi:**
  - > 0 = ada overhead
  - < 0 = adaptation benefits exceed overhead
- **Method:** `calculate_aqe_overhead(time_aqe, time_aqe_no_adapt)`

**Contoh:**
```python
overhead = calculator.calculate_aqe_overhead(1200, 1100)
# Output: 100ms (100ms spent on AQE adaptation)
```

---

## 💻 Usage Examples

### Example 1: Complete Analysis untuk Single Query
```python
from benchmark.metrics_calculator import calculate_all_metrics

result = calculate_all_metrics(
    query_name="SkewJoinTest",
    
    # Partition skew data
    partition_sizes=[100, 250, 150, 120, 980],  # 5 partitions
    
    # AQE optimization
    partitions_before_dpp=1000,
    partitions_after_dpp=300,
    shuffle_partitions_before=200,
    shuffle_partitions_after=50,
    max_partition_before=1000,
    max_partition_after=400,
    
    # Data consistency
    count_aqe=1000000,
    count_non_aqe=1000000,
    
    # Execution performance
    execution_time_ms=1200,
    execution_times=[1200, 1210, 1195],
    time_non_aqe=2000,
    num_records=1000000,
    shuffle_read_bytes=80e6,
    shuffle_write_bytes=80e6,
    input_data_bytes=100e6,
    spilled_bytes=5e6,
    task_times=[100, 105, 110, 200, 95],
    time_aqe_no_adapt=1100,
    
    metadata={"scenario": "skew_80_20", "format": "parquet"}
)

# Access metrics
print(f"CV: {result.partition_skew.coefficient_variation:.3f}")
print(f"DPP Reduction: {result.aqe_optimization.dpp_reduction_percent:.1f}%")
print(f"Data Consistent: {result.data_consistency.is_consistent}")
print(f"Speedup: {result.execution_performance.speedup:.2f}x")
print(f"Time Improvement: {result.execution_performance.time_improvement_percent:.1f}%")
```

---

### Example 2: Integration dengan Benchmark
```python
from benchmark.metrics_calculator import MetricsCalculator

# Inside benchmark execution
calculator = MetricsCalculator()

# After collecting execution data
metrics = calculator.calculate_execution_performance_metrics(
    execution_time_ms=1200,
    execution_times=[1200, 1210, 1195],
    time_non_aqe=2000,
    num_records=1000000,
    shuffle_read_bytes=shuffle_read,
    shuffle_write_bytes=shuffle_write,
    input_data_bytes=input_size,
    spilled_bytes=spill_size,
    task_times=task_execution_times,
)

# Add to BenchmarkResult
benchmark_result.execution_performance = metrics
```

---

## 📈 Integration Points

### 1. MetricsCollector (4_metrics_collector.py)
- Extend `QueryMetrics` untuk include evaluated metrics
- Update `collect_query_metrics()` untuk compute formulas

### 2. Benchmark Modules (1, 2, 3)
- Extract necessary data (partitions, shuffles, task times)
- Call `MetricsCalculator` untuk compute metrics
- Store hasil di BenchmarkResult

### 3. Runner (runner.py)
- Include metrics di summary report
- Display key metrics di console output
- Export full metrics ke JSON

---

## 🎯 Key Metrics untuk Research Paper

**Top 10 Most Important Metrics:**

1. **Time Improvement %** (B.13) - Main performance indicator
2. **Speedup** (B.12) - Easy to understand
3. **Gini Coefficient** (B.4) - Skew measurement
4. **DPP Reduction %** (B.5) - DPP effectiveness
5. **Skew Reduction %** (B.7) - Skew join effectiveness
6. **Shuffle Efficiency** (B.15) - Overhead analysis
7. **Straggler %** (B.18) - Load balancing
8. **Throughput** (B.14) - Resource utilization
9. **Data Consistency** (B.8-B.9) - Correctness
10. **AQE Overhead** (B.19) - Cost of optimization

---

## 📊 Output Format

Semua metrics di-export ke JSON:
```json
{
  "query_name": "RQ1_FilterAndGroup",
  "partition_skew": {
    "mean_partition_size": 142.5,
    "std_dev_partition_size": 39.05,
    "coefficient_variation": 0.274,
    "gini_coefficient": 0.182
  },
  "aqe_optimization": {
    "dpp_reduction_percent": 70.0,
    "coalesce_ratio": 4.0,
    "skew_reduction_percent": 60.0
  },
  "data_consistency": {
    "record_count_diff": 0,
    "record_count_diff_percent": 0.0,
    "is_consistent": true
  },
  "execution_performance": {
    "execution_time_ms": 1200,
    "avg_execution_time_ms": 1239.67,
    "speedup": 1.667,
    "time_improvement_percent": 40.0,
    "throughput_records_per_sec": 833333,
    ...
  }
}
```

---

**Status:** ✅ Complete & Ready for Integration
