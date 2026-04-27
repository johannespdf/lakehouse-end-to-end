# lakehouse-local

Proyek lokal end-to-end untuk arsitektur data lakehouse berbasis:
- **MinIO** (object storage, pengganti S3)
- **Apache Spark** (compute engine + AQE)
- **Apache Iceberg** (table format)
- **Apache Airflow** (workflow scheduler)
- **Hadoop HDFS** (backup storage)

## Arsitektur Layer

```text
Client / Airflow
      ↓
Spark Engine (AQE ON)
      ↓
Iceberg Catalog (lakehouse)
      ↓
MinIO (s3a://lakehouse/{bronze,silver,gold,warehouse})
      ↓
HDFS Backup (hdfs://namenode:9000/backup/...)
```

## Struktur Folder

```text
lakehouse-local/
├── airflow/
│   ├── dags/
│   │   └── lakehouse_pipeline.py
│   ├── config/
│   ├── plugins/
│   ├── Dockerfile
│   └── requirements.txt
├── hdfs/
│   ├── conf/
│   │   ├── core-site.xml
│   │   └── hdfs-site.xml
│   └── init-namenode.sh
├── minio/
│   └── init-minio.sh
├── scripts/
│   └── run-benchmark.sh
├── spark/
│   ├── conf/
│   │   └── spark-defaults.conf
│   ├── jobs/
│   │   ├── ingest_to_bronze.py
│   │   ├── transform_to_silver_gold.py
│   │   ├── backup_to_hdfs.py
│   │   └── benchmark_aqe.py
│   └── Dockerfile
└── docker-compose.yml
```

## Layanan di Docker Compose

Service utama yang dijalankan:
- `minio`
- `spark-master`
- `spark-worker`
- `hdfs-namenode`
- `hdfs-datanode`
- `airflow-webserver`
- `airflow-scheduler`
- `postgres`

Service tambahan bootstrap:
- `minio-init` (membuat bucket + prefix)
- `airflow-init` (migrasi DB + buat user admin)

## Konfigurasi Penting

### 1) MinIO bucket + prefix otomatis
`minio/init-minio.sh` akan membuat:
- bucket: `lakehouse`
- prefix: `bronze/`, `silver/`, `gold/`, `warehouse/`

### 2) Spark AQE + MinIO S3A + Iceberg
`/spark/conf/spark-defaults.conf` sudah mengaktifkan:
- `spark.sql.adaptive.enabled=true`
- `spark.sql.adaptive.coalescePartitions.enabled=true`
- `spark.sql.adaptive.skewJoin.enabled=true`
- `spark.sql.adaptive.localShuffleReader.enabled=true`

Serta S3A MinIO:
- `fs.s3a.endpoint=http://minio:9000`
- `fs.s3a.access.key=minioadmin`
- `fs.s3a.secret.key=minioadmin`
- `fs.s3a.path.style.access=true`
- `fs.s3a.connection.ssl.enabled=false`
- `fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem`

Catalog Iceberg:
- `spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog`
- `spark.sql.catalog.lakehouse.type=hadoop`
- `spark.sql.catalog.lakehouse.warehouse=s3a://lakehouse/warehouse/`

Dependencies:
- `hadoop-aws`
- `aws-java-sdk-bundle`
- `iceberg-spark-runtime`

### 3) HDFS
- `core-site.xml`: `fs.defaultFS=hdfs://namenode:9000`
- `hdfs-site.xml`: `dfs.replication=1`
- NameNode format + start via `hdfs/init-namenode.sh`

## Cara Menjalankan

> Jalankan dari folder `lakehouse-local`. File compose utama ada di `config/docker-compose.yml`.

### Build image
```bash
docker compose -f config/docker-compose.yml build
```

### Start seluruh stack
```bash
docker compose -f config/docker-compose.yml up -d
```

### Cek service
```bash
docker compose -f config/docker-compose.yml ps
```

### Stop stack
```bash
docker compose -f config/docker-compose.yml down
```

### Stop + hapus volume (reset data)
```bash
docker compose -f config/docker-compose.yml down -v
```

## Endpoint penting
- MinIO API: http://localhost:9000
- MinIO Console: http://localhost:9001
  - user/pass: `minioadmin` / `minioadmin`
- Spark Master UI: http://localhost:8080
- Spark Worker UI: http://localhost:8081
- HDFS NameNode UI: http://localhost:9870
- Airflow UI: http://localhost:8088
  - user/pass: `admin` / `admin`
- Upload Portal (FastAPI): http://localhost:8000

## Menjalankan Pipeline

DAG: `lakehouse_local_pipeline`
- Task 1: `ingest_to_bronze`
- Task 2: `transform_to_silver_gold`
- Task 3: `backup_to_hdfs`

Trigger manual dari UI Airflow atau CLI:

```bash
docker compose -f config/docker-compose.yml exec airflow-webserver airflow dags trigger lakehouse_local_pipeline
```

## Benchmark AQE (ON vs OFF)

Jalankan script benchmark:

```bash
./scripts/run-benchmark.sh
```

Hasil benchmark disimpan ke:
- `s3a://lakehouse/gold/benchmark/aqe_result`

## Contoh Output (indikatif)

- Bronze parquet tersedia di `lakehouse/bronze/orders/`
- Tabel Iceberg:
  - `lakehouse.silver.orders`
  - `lakehouse.gold.daily_sales`
- Backup HDFS di:
  - `hdfs://namenode:9000/backup/gold/daily_sales`
- Benchmark AQE menghasilkan metrik:
  - `aqe_off_seconds`
  - `aqe_on_seconds`
  - `improvement_seconds`

## Troubleshooting Singkat

1. **Airflow gagal submit ke Spark**
   - Pastikan `spark-master` up dan `AIRFLOW_CONN_SPARK_DEFAULT` benar.

2. **Error akses MinIO (`s3a`)**
   - Pastikan endpoint `http://minio:9000` dan path-style access aktif.

3. **Iceberg class not found**
   - Pastikan package `iceberg-spark-runtime` ikut di `spark.jars.packages`.

4. **HDFS belum siap**
   - Tunggu NameNode format selesai, cek log:
     ```bash
     docker compose logs -f hdfs-namenode
     ```
