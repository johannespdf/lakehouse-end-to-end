# Dokumentasi Proyek Lakehouse Local

## Pendahuluan

Proyek ini adalah implementasi lokal dari arsitektur data lakehouse end-to-end yang menggunakan teknologi modern untuk pengelolaan data besar. Sistem ini dirancang untuk menjalankan pipeline data dari ingestion hingga analitik dengan performa tinggi.

## Arsitektur Sistem

### Komponen Utama

1. **MinIO** - Object storage yang kompatibel dengan S3 API
2. **Apache Spark** - Engine komputasi dengan Adaptive Query Execution (AQE)
3. **Apache Iceberg** - Table format untuk data lake
4. **Apache Airflow** - Workflow scheduler untuk orchestrasi pipeline
5. **Web Upload App** - API untuk upload file dan trigger pipeline

### Arsitektur Layer

```
Client / Airflow Web UI
         ↓
   Airflow Scheduler
         ↓
   Spark Engine (AQE ON)
         ↓
Iceberg Catalog (Metadata)
         ↓
MinIO (s3a://lakehouse/{bronze,silver,gold,warehouse})
         ↓

```

## Cara Kerja Pipeline Data

### 1. Data Ingestion (Bronze Layer)

**File:** `spark/jobs/ingest_to_bronze.py`

- **Fungsi:** Membuat data sample order dan menyimpannya ke layer bronze
- **Format:** Parquet
- **Lokasi:** `s3a://lakehouse/bronze/orders`
- **Konfigurasi:**
  - Menggunakan Spark session standar
  - Data sample: order_id, customer_id, event_time, amount, status

### 2. Data Transformation (Silver Layer)

**File:** `spark/jobs/transform_to_silver_gold.py`

- **Fungsi:** Membersihkan dan mentransform data dari bronze ke silver dan gold
- **Proses Silver:**
  - Filter status = "PAID"
  - Hapus duplikat berdasarkan order_id
  - Tambah kolom event_day dari event_time
- **Proses Gold:**
  - Aggregasi per customer_id dan event_day
  - Hitung total_orders dan total_amount
- **Format:** Iceberg tables
- **Lokasi:** `lakehouse.silver.orders` dan `lakehouse.gold.daily_sales`

### 3. Data Backup (HDFS)

**File:** `spark/jobs/backup_to_hdfs.py`

- **Fungsi:** Backup data dari MinIO ke HDFS untuk disaster recovery
- **Lokasi Target:** `hdfs://namenode:9000/backup/`

### 4. Orchestrasi dengan Airflow

**File:** `airflow/dags/lakehouse_pipeline.py`

- **Schedule:** @daily
- **Task Sequence:**
  1. `ingest_to_bronze` → 2. `transform_to_silver_gold` → 3. `backup_to_hdfs`
- **Konfigurasi Spark:** AQE enabled, Iceberg extensions, MinIO S3A

### 5. Web Upload Service

**File:** `web-upload-app/app.py`

- **Framework:** FastAPI
- **Fungsi:**
  - Upload file CSV ke MinIO bucket bronze
  - Trigger DAG Airflow untuk processing
- **Endpoint:** POST /upload
- **Authentication:** Basic auth untuk Airflow API

## Konfigurasi Teknis

### MinIO Setup

- **Endpoint:** http://minio:9000
- **Console:** http://localhost:9001
- **Credentials:** minioadmin / minioadmin
- **Bucket:** lakehouse
- **Prefix:** bronze/, silver/, gold/, warehouse/

### Spark Configuration

- **Master:** spark://spark-master:7077
- **AQE:** Enabled untuk optimasi query otomatis
- **Iceberg:** Catalog type hadoop, warehouse di MinIO
- **S3A:** Path style access, no SSL

### Airflow Configuration

- **Web UI:** http://localhost:8088
- **Database:** PostgreSQL
- **Executor:** LocalExecutor
- **User:** admin / admin

## Cara Menjalankan Sistem

### Prerequisites

- Docker dan Docker Compose
- Port 8080, 8088, 9000, 9001, 9870 tersedia

### Langkah Setup

1. **Clone repository:**
   ```bash
   git clone <repository-url>
   cd lakehouse-local
   ```

2. **Build dan start services:**
   ```bash
   docker-compose up --build
   ```

3. **Wait untuk initialization:**
   - MinIO: bucket dan prefix dibuat otomatis
   - Airflow: database migrate dan user admin dibuat
   - Spark: master dan worker siap

4. **Akses services:**
   - Airflow UI: http://localhost:8088 (admin/admin)
   - MinIO Console: http://localhost:9001 (minioadmin/minioadmin)
   - HDFS UI: http://localhost:9870
   - Spark Master: http://localhost:8080

### Menjalankan Pipeline

#### Via Airflow UI

1. Login ke Airflow UI
2. Enable DAG `lakehouse_local_pipeline`
3. Trigger manual atau tunggu schedule harian

#### Via Web Upload

1. POST file ke http://localhost:8000/upload
2. Sistem akan upload ke MinIO dan trigger DAG

#### Via Terminal

```bash
# Manual run Spark jobs
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/jobs/ingest_to_bronze.py
```

## Monitoring dan Troubleshooting

### Logs

- **Airflow:** Container logs atau UI
- **Spark:** http://localhost:8080 (jobs history)
- **MinIO:** Console atau API logs
- **HDFS:** http://localhost:9870/logs

### Common Issues

1. **Spark job fails:** Check MinIO connectivity dan credentials
2. **Iceberg table not found:** Verify catalog configuration
3. **Airflow DAG not running:** Check scheduler status
4. **MinIO connection error:** Verify endpoint dan network

### Benchmarking

**File:** `scripts/run-benchmark.sh`

- Test performa AQE dengan berbagai ukuran data
- Bandingkan dengan AQE disabled

## Keamanan

- MinIO menggunakan credentials default (ubah di production)
- Airflow webserver exposed (gunakan reverse proxy)
- HDFS tanpa kerberos (single node development)
- Web upload app tanpa authentication (tambah JWT/OAuth)

## Development Notes

### Menambah Job Baru

1. Buat Python file di `spark/jobs/`
2. Update DAG di `airflow/dags/lakehouse_pipeline.py`
3. Rebuild Spark image jika perlu dependencies baru

### Modifikasi Schema

- Gunakan Iceberg untuk schema evolution
- Update job sesuai perubahan data source

### Scaling

- Tambah Spark worker untuk komputasi lebih banyak
- Scale MinIO dengan distributed setup
- Gunakan Kubernetes untuk production deployment

## Teknologi Stack

- **Container:** Docker, Docker Compose
- **Storage:** MinIO, HDFS
- **Compute:** Apache Spark 3.x dengan AQE
- **Metadata:** Apache Iceberg
- **Orchestration:** Apache Airflow 2.x
- **API:** FastAPI
- **Language:** Python 3.9+

## Lisensi

Proyek ini untuk educational purposes. Sesuaikan konfigurasi keamanan untuk production use.</content>
<parameter name="filePath">c:\Users\johan\buku-kating\lakehouse-local\DOCUMENTATION.md
