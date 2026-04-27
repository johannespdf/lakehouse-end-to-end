# Panduan Menjalankan Lakehouse-Local di WSL

## Prerequisites

### 1. Install WSL 2
```powershell
# Di PowerShell (as Administrator)
wsl --install
wsl --set-default-version 2

# Pilih distro (recommended: Ubuntu 22.04)
wsl --install -d Ubuntu-22.04
```

### 2. Install Docker Desktop (dengan WSL 2 integration)

1. Download dari https://www.docker.com/products/docker-desktop
2. Pastikan **WSL 2 backend** diaktifkan di Docker Desktop Setting
3. Aktifkan integrasi dengan distro WSL Anda:
   - Settings → Resources → WSL Integration → Enable Ubuntu-22.04

### 3. Verify Setup
```bash
# Di WSL terminal
docker --version
docker-compose --version

# Output example:
# Docker version 26.0.0, build 2ae903e
# Docker Compose version v2.24.0
```

---

## Setup Project di WSL

### 1. Buka WSL Terminal
```powershell
# Di Windows PowerShell, buka WSL
wsl

# Atau direct ke folder tertentu
wsl -d Ubuntu-22.04
```

### 2. Navigate ke Project
```bash
# WSL terminal
cd /mnt/c/Users/johan/buku-kating/lakehouse-local

# Atau symlink untuk kemudahan
ln -s /mnt/c/Users/johan/buku-kating/lakehouse-local ~/lakehouse-local
cd ~/lakehouse-local
```

### 3. Verify Struktur Project
```bash
ls -la

# Output:
# docker-compose.yml
# README.md
# DOCUMENTATION.md
# airflow/
# spark/
# hdfs/
# minio/
# web-upload-app/
```

---

## Build dan Run Services

### 1. Build Images
```bash
# Di folder lakehouse-local
docker-compose build

# Output:
# Building airflow ... done
# Building spark-master ... done
# Building spark-worker ... done
```

### 2. Start All Services
```bash
# Option A: Start di foreground (bisa lihat logs real-time)
docker-compose up

# Option B: Start di background
docker-compose up -d

# Tunggu ~30-45 detik untuk semua services healthy
docker-compose logs -f

# Ctrl+C untuk exit logs
```

### 3. Check Services Status
```bash
docker-compose ps

# Output:
# NAME                IMAGE               STATUS
# minio               minio/minio         Up 30s
# minio-init          minio/mc            Exited (0)
# hdfs-namenode       bde2020/hadoop...   Up 30s
# hdfs-datanode       bde2020/hadoop...   Up 30s
# spark-master        lakehouse-local...  Up 30s
# spark-worker        lakehouse-local...  Up 30s
# airflow-postgres    postgres:15         Up 30s (healthy)
# airflow-init        lakehouse-local...  Exited (0)
# airflow-webserver   lakehouse-local...  Up 25s
# airflow-scheduler   lakehouse-local...  Up 25s
```

---

## Akses Services dari Windows

### 1. Airflow UI
```
URL: http://localhost:8088
Username: admin
Password: admin
```

### 2. MinIO Console
```
URL: http://localhost:9001
Username: minioadmin
Password: minioadmin
```

### 3. HDFS Namenode
```
URL: http://localhost:9870
```

### 4. Spark Master UI
```
URL: http://localhost:8080
```

---

## Testing Workflow

### Test 1: Verify DAG di Airflow
```bash
# Di WSL
docker-compose exec airflow-webserver airflow dags list

# Output:
# dag_id                          | owner  | paused
# lakehouse_local_pipeline        | airflow| False
```

### Test 2: Trigger DAG Manual
```bash
# Opsi A: Via CLI
docker-compose exec airflow-webserver airflow dags trigger lakehouse_local_pipeline

# Opsi B: Via UI
# 1. Buka http://localhost:8088
# 2. Klik DAG "lakehouse_local_pipeline"
# 3. Klik tombol "Trigger DAG"
```

### Test 3: Check Spark Job Logs
```bash
# Lihat logs dari SparkSubmitOperator
docker-compose logs -f airflow-scheduler

# Atau lihat di Spark UI: http://localhost:8080
```

### Test 4: Verify Data di MinIO
```bash
# Buka MinIO Console: http://localhost:9001
# Login dengan minioadmin/minioadmin
# Klik bucket "lakehouse"
# Verify folder: bronze/, silver/, gold/, warehouse/
```

### Test 5: Upload File via Web API
```bash
# Di WSL (atau CMD Windows)
curl -X POST -F "file=@/path/to/your/file.csv" http://localhost:8080/upload

# Contoh response:
# {
#   "status": "success",
#   "bucket": "lakehouse",
#   "file": "general/20250115_120000_data.csv",
#   "full_path": "s3a://lakehouse/general/20250115_120000_data.csv",
#   "airflow_triggered": true,
#   "dag_id": "lakehouse_local_pipeline"
# }
```

---

## Useful Commands

### Logs
```bash
# Semua services
docker-compose logs

# Specific service
docker-compose logs airflow-webserver
docker-compose logs spark-master
docker-compose logs -f minio  # real-time

# Last N lines
docker-compose logs --tail 50 airflow-scheduler
```

### Exec Commands
```bash
# Run command di container
docker-compose exec airflow-webserver airflow dags list

# Interactive shell
docker-compose exec spark-master /bin/bash

# Run Spark shell
docker-compose exec spark-master spark-shell
```

### Stop Services
```bash
# Stop semua (keep volumes)
docker-compose stop

# Remove containers (keep volumes)
docker-compose down

# Remove everything (include volumes)
docker-compose down -v
```

### Restart
```bash
# Restart single service
docker-compose restart airflow-scheduler

# Restart all
docker-compose restart

# Full reset
docker-compose down -v && docker-compose up -d
```

---

## Upload File Testing

### Via Python Request
```python
import requests

file_path = "/path/to/your/data.csv"
with open(file_path, 'rb') as f:
    files = {'file': f}
    response = requests.post('http://localhost:8080/upload', files=files)
    print(response.json())
```

### Via cURL (WSL atau Windows CMD)
```bash
# Single file
curl -X POST -F "file=@data.csv" http://localhost:8080/upload

# Multiple files
curl -X POST -F "file=@file1.csv" -F "file=@file2.csv" http://localhost:8080/upload
```

---

## Troubleshooting

### Issue 1: Containers Error saat Start
```bash
# Check detailed error
docker-compose logs <service-name>

# Full rebuild
docker-compose down -v
docker-compose build --no-cache
docker-compose up -d
```

### Issue 2: Port Already in Use
```bash
# Find process using port
lsof -i :8088  # Airflow
lsof -i :9000  # MinIO
lsof -i :9001  # MinIO Console
lsof -i :7077  # Spark Master

# Kill process (Windows PowerShell)
Stop-Process -Id <PID> -Force

# Atau change port di docker-compose.yml:
# ports:
#   - "8088:8080"  # change first port
```

### Issue 3: Airflow DAG Not Found
```bash
# Verify DAG file exists
docker-compose exec airflow-webserver ls -la /opt/airflow/dags/

# Refresh DAG (Airflow will scan every 5 sec)
docker-compose restart airflow-scheduler

# Clear cache
docker-compose exec airflow-webserver airflow db clear
```

### Issue 4: Spark Job Fails
```bash
# Check Spark master logs
docker-compose logs spark-master

# Monitor in Spark UI
# http://localhost:8080 → Applications → Check job status

# Check if S3A / MinIO connectivity issue
docker-compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
  /opt/spark/jobs/ingest_to_bronze.py
```

### Issue 5: File Upload Not Triggering DAG
```bash
# Check web-upload-app logs
docker-compose logs web-upload-app

# Verify Airflow API accessible
curl -u admin:admin http://localhost:8088/api/v1/dags

# Check if DAG_ID matches
docker-compose exec airflow-webserver airflow dags list | grep lakehouse
```

---

## Performance Tips

### 1. Limit Resources (di docker-compose.yml)
```yaml
services:
  spark-master:
    deploy:
      resources:
        limits:
          memory: 2G  # max memory
        reservations:
          memory: 1G  # min memory
```

### 2. Enable BuildKit (faster image build)
```bash
export DOCKER_BUILDKIT=1
docker-compose build
```

### 3. Use Named Volumes (more efficient)
```bash
# Already in docker-compose.yml
volumes:
  - minio-data:/data
  - postgres-data:/var/lib/postgresql/data
```

---

## Monitoring via WSL

### Real-time Metrics
```bash
# CPU & Memory usage
docker stats

# Network
docker network inspect lakehouse-local

# Disk usage (volumes)
docker volume ls
docker volume inspect lakehouse-local_minio-data
```

### Health Check
```bash
# Script untuk monitor services
#!/bin/bash
while true; do
  echo "=== Services Status ==="
  docker-compose ps
  echo "=== Airflow Health ==="
  curl -s http://localhost:8088/health | jq .
  echo ""
  sleep 10
done

# Run script
chmod +x monitor.sh
./monitor.sh
```

---

## Cleanup

### Remove All (Production Ready)
```bash
# Stop services
docker-compose down -v

# Remove images jika perlu
docker image rm lakehouse-local_spark-master
docker image rm lakehouse-local_airflow

# Remove dangling images
docker image prune -f
```

---

## Next Steps

1. ✅ Verify semua services running healthy
2. ✅ Test manual DAG trigger
3. ✅ Upload sample file via web
4. ✅ Monitor di Airflow UI
5. ✅ Check results di MinIO
6. ✅ Verify Iceberg tables created
7. 📝 Adjust pipeline sesuai kebutuhan

Enjoy! 🚀
