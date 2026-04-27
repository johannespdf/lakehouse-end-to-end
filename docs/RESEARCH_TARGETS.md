# Research Targets dan Objectives

## 1. Pengaruh AQE terhadap Performa Eksekusi

**Target Penelitian:**
- Menganalisis pengaruh AQE terhadap performa pemrosesan big data pada arsitektur Data Lakehouse
- Mengukur: waktu eksekusi, efisiensi sumber daya, alur pipeline pemrosesan data

**Metrics yang Diukur:**
- Execution time (seconds)
- Memory consumption (MB)
- CPU utilization (%)
- I/O throughput (MB/s)
- Number of tasks & stages
- Spill size (if applicable)

**Test Scenarios:**
- Simple queries (filtering + grouping)
- Complex queries (multiple joins + aggregation)
- Large-scale aggregations

---

## 2. Mekanisme Optimasi AQE (Skew Join & DPP)

**Target Penelitian:**
- Mengevaluasi efektivitas Skew Join Optimization dan Dynamic Partition Pruning
- Menganalisis dampak terhadap data skew dan stabilisasi beban komputasi

**AQE Features:**
1. **Skew Join Optimization**
   - Detect skewed partitions
   - Measure repartitioning benefits
   
2. **Dynamic Partition Pruning (DPP)**
   - Measure partition elimination
   - Track filter pushdown effectiveness

3. **Coalesce Partitions**
   - Measure post-shuffle partition reduction
   
4. **Local Shuffle Reader**
   - Measure local read optimization

**Test Scenarios:**
- Join pada skewed columns (80-20, 90-10 distribution)
- Filter queries pada partitioned tables
- Multi-way joins dengan skew data

---

## 3. Perbandingan Format Data

**Target Penelitian:**
- Perbandingan performa sistem antara CSV, Parquet, Iceberg pada medallion architecture
- Analisis dampak format terhadap transformasi data pada setiap layer

**Format yang Diuji:**
1. **CSV** - Raw text format
2. **Parquet** - Columnar format (Snappy compression)
3. **Iceberg** - Apache Iceberg table format

**Layers dalam Medallion:**
- **Bronze Layer** - Raw data ingestion
- **Silver Layer** - Cleaned & deduplicated data
- **Gold Layer** - Business-ready aggregations

**Metrics:**
- Read/Write performance per format
- Storage efficiency (compression ratio)
- Query optimization effectiveness
- ACID compliance & time-travel queries

---

## Implementation Roadmap

### Phase 1: Data Generation
- Generate synthetic datasets dengan skew distribution
- Export ke 3 formats (CSV, Parquet, Iceberg)
- Prepare test data untuk all scenarios

### Phase 2: Benchmark Development
- Implement benchmark suite (RQ1, RQ2, RQ3)
- Setup metrics collection
- Create test runners

### Phase 3: Execution & Analysis
- Run comprehensive benchmarks
- Collect metrics & execution plans
- Generate analysis reports

### Phase 4: Documentation
- Document findings
- Create visualizations
- Prepare research papers
