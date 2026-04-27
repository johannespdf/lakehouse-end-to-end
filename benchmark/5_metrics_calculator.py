"""
Evaluation Metrics Calculator for AQE Research

Implements all evaluation formulas from research appendix:
- Partition skew analysis (B.1-B.4)
- AQE optimization metrics (B.5-B.7)
- Data consistency (B.8-B.9)
- Execution performance (B.10-B.19)

Formulas Reference:
B.1:  µp = (1/m) * Σ pi
B.2:  σp = sqrt((1/m) * Σ (pi - µp)²)
B.3:  CV = σp / µp
B.4:  G = (Σ Σ |pi - pj|) / (2 * m² * µp)
B.5:  DPP_Reduction = (Pbefore - Pafter) / Pbefore * 100%
B.6:  CoalesceRatio = Pshuffle,initial / Pshuffle,final
B.7:  SkewReduction = (p_before_max - p_after_max) / p_before_max * 100%
B.8:  ∆count = NAQE - Nnon-AQE
B.9:  ∆count% = (NAQE - Nnon-AQE) / Nnon-AQE * 100%
B.10: T = tend - tstart
B.11: T = (1/n) * Σ Ti
B.12: Speedup = Tnon-AQE / TAQE
B.13: ∆T(%) = (Tnon-AQE - TAQE) / Tnon-AQE * 100%
B.14: Throughput = Nrecords / T
B.15: ShuffleEff = (Sread + Swrite) / Dinput
B.16: SpillRate = Bspilled / Swrite
B.17: StragglerRatio = max(ti) / median(ti)
B.18: Straggler% = count(ti > 1.5*median(ti)) / m * 100%
B.19: TAQE_overhead = TAQE - TAQE_noAdapt
"""

import statistics
import numpy as np
from dataclasses import dataclass, field, asdict
from typing import List, Dict, Optional, Tuple
from enum import Enum


class MetricCategory(Enum):
    """Metric categories for organization."""
    PARTITION_SKEW = "partition_skew"
    AQE_OPTIMIZATION = "aqe_optimization"
    DATA_CONSISTENCY = "data_consistency"
    EXECUTION_PERFORMANCE = "execution_performance"


@dataclass
class PartitionSkewMetrics:
    """
    Partition Skew Analysis Metrics (B.1-B.4)
    
    Used to measure data distribution skewness across partitions.
    """
    mean_partition_size: float = 0.0  # µp (B.1)
    std_dev_partition_size: float = 0.0  # σp (B.2)
    coefficient_variation: float = 0.0  # CV (B.3)
    gini_coefficient: float = 0.0  # G (B.4)
    
    def to_dict(self) -> Dict:
        return asdict(self)


@dataclass
class AQEOptimizationMetrics:
    """
    AQE Optimization Metrics (B.5-B.7)
    
    Measures effectiveness of AQE optimization techniques.
    """
    dpp_reduction_percent: float = 0.0  # DPP_Reduction (B.5)
    coalesce_ratio: float = 0.0  # CoalesceRatio (B.6)
    skew_reduction_percent: float = 0.0  # SkewReduction (B.7)
    
    def to_dict(self) -> Dict:
        return asdict(self)


@dataclass
class DataConsistencyMetrics:
    """
    Data Consistency Metrics (B.8-B.9)
    
    Ensures data integrity between AQE and non-AQE execution.
    """
    record_count_diff: int = 0  # ∆count (B.8)
    record_count_diff_percent: float = 0.0  # ∆count% (B.9)
    is_consistent: bool = True  # Derived: ∆count == 0
    
    def to_dict(self) -> Dict:
        return asdict(self)


@dataclass
class ExecutionPerformanceMetrics:
    """
    Execution Performance Metrics (B.10-B.19)
    
    Comprehensive performance measurements.
    """
    # Timing metrics
    execution_time_ms: float = 0.0  # T (B.10)
    avg_execution_time_ms: float = 0.0  # T (B.11)
    speedup: float = 0.0  # (B.12)
    time_improvement_percent: float = 0.0  # ∆T(%) (B.13)
    
    # Throughput & efficiency
    throughput_records_per_sec: float = 0.0  # (B.14)
    shuffle_efficiency: float = 0.0  # ShuffleEff (B.15)
    spill_rate: float = 0.0  # SpillRate (B.16)
    
    # Straggler analysis
    straggler_ratio: float = 0.0  # (B.17)
    straggler_percent: float = 0.0  # (B.18)
    
    # AQE overhead
    aqe_runtime_overhead_ms: float = 0.0  # TAQE_overhead (B.19)
    
    def to_dict(self) -> Dict:
        return asdict(self)


@dataclass
class ComprehensiveMetricsResult:
    """Container for all evaluation metrics."""
    query_name: str
    
    partition_skew: PartitionSkewMetrics = field(default_factory=PartitionSkewMetrics)
    aqe_optimization: AQEOptimizationMetrics = field(default_factory=AQEOptimizationMetrics)
    data_consistency: DataConsistencyMetrics = field(default_factory=DataConsistencyMetrics)
    execution_performance: ExecutionPerformanceMetrics = field(default_factory=ExecutionPerformanceMetrics)
    
    metadata: Dict = field(default_factory=dict)
    
    def to_dict(self) -> Dict:
        return {
            "query_name": self.query_name,
            "partition_skew": self.partition_skew.to_dict(),
            "aqe_optimization": self.aqe_optimization.to_dict(),
            "data_consistency": self.data_consistency.to_dict(),
            "execution_performance": self.execution_performance.to_dict(),
            "metadata": self.metadata,
        }


class MetricsCalculator:
    """
    Calculator for evaluation metrics using research formulas.
    
    Provides methods for computing all 18 evaluation metrics.
    """
    
    # ========================================================================
    # A. PARTITION SKEW METRICS (B.1-B.4)
    # ========================================================================
    
    @staticmethod
    def calculate_mean_partition_size(partition_sizes: List[float]) -> float:
        """
        B.1: Mean Partition Size
        µp = (1/m) * Σ pi
        
        Args:
            partition_sizes: List of partition sizes in bytes
        
        Returns:
            Mean partition size in bytes
        """
        if not partition_sizes:
            return 0.0
        return sum(partition_sizes) / len(partition_sizes)
    
    @staticmethod
    def calculate_std_dev_partition_size(partition_sizes: List[float], mean: Optional[float] = None) -> float:
        """
        B.2: Standard Deviation of Partition Size
        σp = sqrt((1/m) * Σ (pi - µp)²)
        
        Args:
            partition_sizes: List of partition sizes
            mean: Pre-calculated mean (if None, will be calculated)
        
        Returns:
            Standard deviation
        """
        if not partition_sizes or len(partition_sizes) < 2:
            return 0.0
        
        if mean is None:
            mean = MetricsCalculator.calculate_mean_partition_size(partition_sizes)
        
        variance = sum((x - mean) ** 2 for x in partition_sizes) / len(partition_sizes)
        return variance ** 0.5
    
    @staticmethod
    def calculate_coefficient_variation(partition_sizes: List[float]) -> float:
        """
        B.3: Coefficient of Variation
        CV = σp / µp
        
        Measures relative variability of partition sizes.
        Higher CV = more skewed distribution.
        
        Args:
            partition_sizes: List of partition sizes
        
        Returns:
            Coefficient of variation (dimensionless)
        """
        mean = MetricsCalculator.calculate_mean_partition_size(partition_sizes)
        if mean == 0:
            return 0.0
        
        std_dev = MetricsCalculator.calculate_std_dev_partition_size(partition_sizes, mean)
        return std_dev / mean
    
    @staticmethod
    def calculate_gini_coefficient(partition_sizes: List[float]) -> float:
        """
        B.4: Gini Coefficient for Partition Skew
        G = (Σ Σ |pi - pj|) / (2 * m² * µp)
        
        Measures inequality in partition size distribution.
        Range: [0, 1] where 0 = perfect equality, 1 = perfect inequality
        
        Args:
            partition_sizes: List of partition sizes
        
        Returns:
            Gini coefficient (0 to 1)
        """
        if not partition_sizes or len(partition_sizes) < 2:
            return 0.0
        
        m = len(partition_sizes)
        mean = MetricsCalculator.calculate_mean_partition_size(partition_sizes)
        
        if mean == 0:
            return 0.0
        
        # Calculate sum of absolute differences
        sum_diff = 0.0
        for i in range(m):
            for j in range(m):
                sum_diff += abs(partition_sizes[i] - partition_sizes[j])
        
        # Apply formula
        gini = sum_diff / (2 * m * m * mean)
        return min(gini, 1.0)  # Ensure result <= 1
    
    @staticmethod
    def calculate_partition_skew_metrics(partition_sizes: List[float]) -> PartitionSkewMetrics:
        """
        Calculate all partition skew metrics (B.1-B.4).
        
        Args:
            partition_sizes: List of partition sizes in bytes
        
        Returns:
            PartitionSkewMetrics object
        """
        mean = MetricsCalculator.calculate_mean_partition_size(partition_sizes)
        std_dev = MetricsCalculator.calculate_std_dev_partition_size(partition_sizes, mean)
        cv = MetricsCalculator.calculate_coefficient_variation(partition_sizes)
        gini = MetricsCalculator.calculate_gini_coefficient(partition_sizes)
        
        return PartitionSkewMetrics(
            mean_partition_size=mean,
            std_dev_partition_size=std_dev,
            coefficient_variation=cv,
            gini_coefficient=gini,
        )
    
    # ========================================================================
    # B. AQE OPTIMIZATION METRICS (B.5-B.7)
    # ========================================================================
    
    @staticmethod
    def calculate_dpp_reduction(partitions_before: int, partitions_after: int) -> float:
        """
        B.5: Dynamic Partition Pruning Reduction
        DPP_Reduction = (Pbefore - Pafter) / Pbefore * 100%
        
        Args:
            partitions_before: Number of partitions before DPP
            partitions_after: Number of partitions after DPP
        
        Returns:
            Reduction percentage (0-100%)
        """
        if partitions_before == 0:
            return 0.0
        return ((partitions_before - partitions_after) / partitions_before) * 100.0
    
    @staticmethod
    def calculate_coalesce_ratio(partitions_before_shuffle: int, partitions_after_shuffle: int) -> float:
        """
        B.6: Shuffle Coalescing Ratio
        CoalesceRatio = Pshuffle,initial / Pshuffle,final
        
        Measures how many shuffle partitions are coalesced.
        > 1 means partitions were reduced.
        
        Args:
            partitions_before_shuffle: Initial shuffle partitions
            partitions_after_shuffle: Final shuffle partitions
        
        Returns:
            Coalesce ratio (typically > 1 if beneficial)
        """
        if partitions_after_shuffle == 0:
            return 0.0
        return partitions_before_shuffle / partitions_after_shuffle
    
    @staticmethod
    def calculate_skew_reduction(max_partition_before: float, max_partition_after: float) -> float:
        """
        B.7: Skew Join Reduction
        SkewReduction = (p_before_max - p_after_max) / p_before_max * 100%
        
        Measures reduction in max partition size due to skew join optimization.
        
        Args:
            max_partition_before: Max partition size before optimization
            max_partition_after: Max partition size after optimization
        
        Returns:
            Reduction percentage (0-100%)
        """
        if max_partition_before == 0:
            return 0.0
        return ((max_partition_before - max_partition_after) / max_partition_before) * 100.0
    
    @staticmethod
    def calculate_aqe_optimization_metrics(
        partitions_before_dpp: int,
        partitions_after_dpp: int,
        shuffle_partitions_before: int,
        shuffle_partitions_after: int,
        max_partition_before: float,
        max_partition_after: float,
    ) -> AQEOptimizationMetrics:
        """
        Calculate all AQE optimization metrics (B.5-B.7).
        """
        dpp_reduction = MetricsCalculator.calculate_dpp_reduction(
            partitions_before_dpp, partitions_after_dpp
        )
        coalesce_ratio = MetricsCalculator.calculate_coalesce_ratio(
            shuffle_partitions_before, shuffle_partitions_after
        )
        skew_reduction = MetricsCalculator.calculate_skew_reduction(
            max_partition_before, max_partition_after
        )
        
        return AQEOptimizationMetrics(
            dpp_reduction_percent=dpp_reduction,
            coalesce_ratio=coalesce_ratio,
            skew_reduction_percent=skew_reduction,
        )
    
    # ========================================================================
    # C. DATA CONSISTENCY METRICS (B.8-B.9)
    # ========================================================================
    
    @staticmethod
    def calculate_record_count_diff(count_aqe: int, count_non_aqe: int) -> Tuple[int, float, bool]:
        """
        B.8 & B.9: Data Consistency
        ∆count = NAQE - Nnon-AQE
        ∆count% = (NAQE - Nnon-AQE) / Nnon-AQE * 100%
        
        Args:
            count_aqe: Record count with AQE
            count_non_aqe: Record count without AQE
        
        Returns:
            Tuple of (diff_count, diff_percent, is_consistent)
        """
        diff = count_aqe - count_non_aqe
        
        if count_non_aqe == 0:
            diff_percent = 0.0 if count_aqe == 0 else float('inf')
        else:
            diff_percent = (diff / count_non_aqe) * 100.0
        
        is_consistent = (diff == 0)
        
        return diff, diff_percent, is_consistent
    
    @staticmethod
    def calculate_data_consistency_metrics(count_aqe: int, count_non_aqe: int) -> DataConsistencyMetrics:
        """Calculate data consistency metrics (B.8-B.9)."""
        diff, diff_percent, is_consistent = MetricsCalculator.calculate_record_count_diff(
            count_aqe, count_non_aqe
        )
        
        return DataConsistencyMetrics(
            record_count_diff=diff,
            record_count_diff_percent=diff_percent,
            is_consistent=is_consistent,
        )
    
    # ========================================================================
    # D. EXECUTION PERFORMANCE METRICS (B.10-B.19)
    # ========================================================================
    
    @staticmethod
    def calculate_speedup(time_non_aqe: float, time_aqe: float) -> float:
        """
        B.12: Speedup
        Speedup = Tnon-AQE / TAQE
        
        How many times faster AQE is compared to non-AQE.
        > 1 means AQE is faster.
        
        Args:
            time_non_aqe: Execution time without AQE (ms)
            time_aqe: Execution time with AQE (ms)
        
        Returns:
            Speedup ratio
        """
        if time_aqe == 0:
            return 0.0
        return time_non_aqe / time_aqe
    
    @staticmethod
    def calculate_time_improvement_percent(time_non_aqe: float, time_aqe: float) -> float:
        """
        B.13: Percentage Time Improvement
        ∆T(%) = (Tnon-AQE - TAQE) / Tnon-AQE * 100%
        
        Improvement percentage (positive = faster with AQE).
        
        Args:
            time_non_aqe: Execution time without AQE (ms)
            time_aqe: Execution time with AQE (ms)
        
        Returns:
            Improvement percentage (-∞ to 100%)
        """
        if time_non_aqe == 0:
            return 0.0
        return ((time_non_aqe - time_aqe) / time_non_aqe) * 100.0
    
    @staticmethod
    def calculate_throughput(num_records: int, execution_time_ms: float) -> float:
        """
        B.14: Throughput
        Throughput = Nrecords / T
        
        Args:
            num_records: Number of records processed
            execution_time_ms: Execution time in milliseconds
        
        Returns:
            Records per second
        """
        if execution_time_ms == 0:
            return 0.0
        return (num_records / execution_time_ms) * 1000.0  # Convert to records/sec
    
    @staticmethod
    def calculate_shuffle_efficiency(shuffle_read_bytes: float, shuffle_write_bytes: float, 
                                    input_data_bytes: float) -> float:
        """
        B.15: Shuffle Efficiency
        ShuffleEff = (Sread + Swrite) / Dinput
        
        Lower values are better (less shuffle overhead).
        
        Args:
            shuffle_read_bytes: Total shuffle read bytes
            shuffle_write_bytes: Total shuffle write bytes
            input_data_bytes: Input data size in bytes
        
        Returns:
            Shuffle efficiency ratio
        """
        if input_data_bytes == 0:
            return 0.0
        total_shuffle = shuffle_read_bytes + shuffle_write_bytes
        return total_shuffle / input_data_bytes
    
    @staticmethod
    def calculate_spill_rate(spilled_bytes: float, shuffle_write_bytes: float) -> float:
        """
        B.16: Spill Rate
        SpillRate = Bspilled / Swrite
        
        Ratio of spilled data to shuffle write.
        0 = no spill (best), 1 = all data spilled.
        
        Args:
            spilled_bytes: Bytes spilled to disk
            shuffle_write_bytes: Total shuffle write bytes
        
        Returns:
            Spill rate (0 to 1+)
        """
        if shuffle_write_bytes == 0:
            return 0.0
        return spilled_bytes / shuffle_write_bytes
    
    @staticmethod
    def calculate_straggler_ratio(task_times: List[float]) -> float:
        """
        B.17: Straggler Ratio
        StragglerRatio = max(ti) / median(ti)
        
        How much slower the slowest task is vs median.
        > 1.5 indicates significant stragglers.
        
        Args:
            task_times: List of task execution times
        
        Returns:
            Straggler ratio
        """
        if not task_times or len(task_times) == 0:
            return 0.0
        
        median_time = statistics.median(task_times)
        if median_time == 0:
            return 0.0
        
        max_time = max(task_times)
        return max_time / median_time
    
    @staticmethod
    def calculate_straggler_percent(task_times: List[float]) -> float:
        """
        B.18: Straggler Task Percentage
        Straggler% = count(ti > 1.5*median(ti)) / m * 100%
        
        Percentage of tasks that are significantly slower.
        
        Args:
            task_times: List of task execution times
        
        Returns:
            Straggler percentage (0-100%)
        """
        if not task_times or len(task_times) == 0:
            return 0.0
        
        median_time = statistics.median(task_times)
        threshold = 1.5 * median_time
        
        num_stragglers = sum(1 for t in task_times if t > threshold)
        return (num_stragglers / len(task_times)) * 100.0
    
    @staticmethod
    def calculate_aqe_overhead(time_aqe: float, time_aqe_no_adapt: float) -> float:
        """
        B.19: AQE Runtime Overhead
        TAQE_overhead = TAQE - TAQE_noAdapt
        
        Additional time spent on AQE adaptation logic.
        Positive = overhead, Negative = adaptation benefits exceeded overhead.
        
        Args:
            time_aqe: Total execution time with AQE
            time_aqe_no_adapt: Execution time without adaptation (but AQE on)
        
        Returns:
            Overhead in milliseconds
        """
        return time_aqe - time_aqe_no_adapt
    
    @staticmethod
    def calculate_execution_performance_metrics(
        execution_time_ms: float,
        execution_times: List[float],
        time_non_aqe: float,
        num_records: int,
        shuffle_read_bytes: float,
        shuffle_write_bytes: float,
        input_data_bytes: float,
        spilled_bytes: float,
        task_times: List[float],
        time_aqe_no_adapt: float = None,
    ) -> ExecutionPerformanceMetrics:
        """
        Calculate all execution performance metrics (B.10-B.19).
        """
        # B.11: Average execution time
        avg_time = (sum(execution_times) / len(execution_times)) if execution_times else execution_time_ms
        
        # B.12-B.13: Speedup and improvement
        speedup = MetricsCalculator.calculate_speedup(time_non_aqe, execution_time_ms)
        time_improvement = MetricsCalculator.calculate_time_improvement_percent(time_non_aqe, execution_time_ms)
        
        # B.14: Throughput
        throughput = MetricsCalculator.calculate_throughput(num_records, execution_time_ms)
        
        # B.15-B.16: Shuffle efficiency and spill rate
        shuffle_eff = MetricsCalculator.calculate_shuffle_efficiency(
            shuffle_read_bytes, shuffle_write_bytes, input_data_bytes
        )
        spill_rate = MetricsCalculator.calculate_spill_rate(spilled_bytes, shuffle_write_bytes)
        
        # B.17-B.18: Straggler analysis
        straggler_ratio = MetricsCalculator.calculate_straggler_ratio(task_times)
        straggler_pct = MetricsCalculator.calculate_straggler_percent(task_times)
        
        # B.19: AQE overhead
        aqe_overhead = (
            MetricsCalculator.calculate_aqe_overhead(execution_time_ms, time_aqe_no_adapt)
            if time_aqe_no_adapt is not None else 0.0
        )
        
        return ExecutionPerformanceMetrics(
            execution_time_ms=execution_time_ms,
            avg_execution_time_ms=avg_time,
            speedup=speedup,
            time_improvement_percent=time_improvement,
            throughput_records_per_sec=throughput,
            shuffle_efficiency=shuffle_eff,
            spill_rate=spill_rate,
            straggler_ratio=straggler_ratio,
            straggler_percent=straggler_pct,
            aqe_runtime_overhead_ms=aqe_overhead,
        )


# ============================================================================
# Convenience Functions
# ============================================================================

def calculate_all_metrics(
    query_name: str,
    # Partition skew data
    partition_sizes: List[float] = None,
    # AQE optimization data
    partitions_before_dpp: int = 0,
    partitions_after_dpp: int = 0,
    shuffle_partitions_before: int = 0,
    shuffle_partitions_after: int = 0,
    max_partition_before: float = 0.0,
    max_partition_after: float = 0.0,
    # Data consistency
    count_aqe: int = 0,
    count_non_aqe: int = 0,
    # Execution performance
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
) -> ComprehensiveMetricsResult:
    """
    Calculate all evaluation metrics in one call.
    
    Returns:
        ComprehensiveMetricsResult with all metrics computed
    """
    result = ComprehensiveMetricsResult(query_name=query_name)
    
    # Calculate partition skew metrics
    if partition_sizes:
        result.partition_skew = MetricsCalculator.calculate_partition_skew_metrics(partition_sizes)
    
    # Calculate AQE optimization metrics
    result.aqe_optimization = MetricsCalculator.calculate_aqe_optimization_metrics(
        partitions_before_dpp, partitions_after_dpp,
        shuffle_partitions_before, shuffle_partitions_after,
        max_partition_before, max_partition_after,
    )
    
    # Calculate data consistency metrics
    result.data_consistency = MetricsCalculator.calculate_data_consistency_metrics(
        count_aqe, count_non_aqe
    )
    
    # Calculate execution performance metrics
    if execution_times is None:
        execution_times = [execution_time_ms]
    if task_times is None:
        task_times = [execution_time_ms]
    
    result.execution_performance = MetricsCalculator.calculate_execution_performance_metrics(
        execution_time_ms, execution_times, time_non_aqe, num_records,
        shuffle_read_bytes, shuffle_write_bytes, input_data_bytes,
        spilled_bytes, task_times, time_aqe_no_adapt,
    )
    
    result.metadata = metadata or {}
    
    return result
