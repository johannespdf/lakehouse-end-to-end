# System Architecture

## Overview

```
┌─────────────────────────────────────────────────────────┐
│  Client / Airflow                                       │
│  (Web Upload App / DAG Scheduler)                       │
└────────────────────┬────────────────────────────────────┘
                     │
┌────────────────────▼────────────────────────────────────┐
│  Spark Engine                                           │
│  - AQE Enabled (with all optimizations)                 │
│  - Adaptive Coalescing, Skew Join, DPP, Local Shuffle  │
└────────────────────┬────────────────────────────────────┘
                     │
┌────────────────────▼────────────────────────────────────┐
│  Medallion Architecture                                 │
│                                                          │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  │
│  │ Bronze Layer │──│ Silver Layer │──│ Gold Layer   │  │
│  │ (Raw Data)   │  │ (Cleaned)    │  │ (Business)   │  │
│  └──────────────┘  └──────────────┘  └──────────────┘  │
│                                                          │
│  Formats: Parquet, Iceberg, CSV                         │
└────────────────────┬────────────────────────────────────┘
                     │
┌────────────────────▼────────────────────────────────────┐
│  Storage Layer                                          │
│                                                          │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  │
│  │ MinIO        │  │ HDFS Backup  │  │ Metadata     │  │
│  │ (s3a://)     │  │ (hdfs://)    │  │ (Iceberg)    │  │
│  └──────────────┘  └──────────────┘  └──────────────┘  │
└─────────────────────────────────────────────────────────┘
```

## Components

### 1. Airflow
- **Role:** Workflow orchestration
- **Location:** `airflow/`
- **DAG:** `lakehouse_pipeline.py`
  - Daily schedule
  - Bronze → Silver → Gold → Backup

### 2. Spark
- **Role:** Computation engine
- **Location:** `spark/`
- **Jobs:**
  - `ingest_to_bronze.py` - Data ingestion
  - `transform_to_silver_gold.py` - Transformation
  - `backup_to_hdfs.py` - Disaster recovery

### 3. MinIO
- **Role:** Object storage (S3-compatible)
- **Location:** `minio/`
- **Buckets:** lakehouse/{bronze,silver,gold,warehouse}

### 4. HDFS
- **Role:** Backup storage
- **Location:** `hdfs/`
- **Data Path:** hdfs://namenode:9000/backup/

### 5. Web Upload App
- **Role:** Data upload service
- **Technology:** FastAPI
- **Location:** `web-upload-app/`

---

## Configuration Files

All configs moved to `config/` folder:
- `docker-compose.yml` - Full production setup
- `docker-compose.simple.yml` - Minimal setup
- `core-site.xml` - Hadoop configuration
- Individual configs in subfolder configs

---

## Folder Structure

```
lakehouse-local/
├── airflow/                # Airflow configs & DAGs
├── hdfs/                   # HDFS configs & scripts
├── minio/                  # MinIO initialization
├── spark/                  # Spark jobs & configs
├── web-upload-app/         # FastAPI upload service
├── scripts/                # Utility scripts
├── config/                 # Docker & system configs
├── benchmark/              # Benchmark suite (NEW)
├── tests/                  # Test suite (NEW)
├── reports/                # Results & reports (NEW)
├── docs/                   # Documentation (NEW)
├── logs/                   # Application & benchmark logs (NEW)
├── README.md               # Main documentation
└── .gitignore              # Git ignore rules
```
