from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.responses import HTMLResponse
from minio import Minio
from minio.error import S3Error
import requests
from datetime import datetime
import logging
import os

# =====================================================
# Logging Configuration
# =====================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

# =====================================================
# FastAPI App
# =====================================================

app = FastAPI(
    title="Lakehouse Upload Service",
    description="Upload file -> MinIO -> Trigger Airflow",
    version="1.1"
)

# =====================================================
# Environment Configuration
# =====================================================

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")

AIRFLOW_URL = os.getenv(
    "AIRFLOW_URL",
    "http://airflow-webserver:8080"
)

AIRFLOW_USERNAME = os.getenv("AIRFLOW_USERNAME", "admin")
AIRFLOW_PASSWORD = os.getenv("AIRFLOW_PASSWORD", "admin")

# FIX 1: DAG ID disamakan dengan yang ada di Airflow
DAG_ID = os.getenv("DAG_ID", "lakehouse_local_pipeline")

# FIX 2: Bucket diubah ke "lakehouse" agar konsisten dengan path Spark
BUCKET_NAME = os.getenv("MINIO_BUCKET", "lakehouse")

# =====================================================
# MinIO Client
# =====================================================

client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)

# =====================================================
# Helper: Ensure Bucket Exists
# =====================================================

def ensure_bucket(bucket_name: str) -> None:
    try:
        if not client.bucket_exists(bucket_name):
            client.make_bucket(bucket_name)
            logger.info(f"Bucket created: {bucket_name}")
        else:
            logger.info(f"Bucket already exists: {bucket_name}")
    except S3Error as e:
        logger.error(f"MinIO error saat cek/buat bucket: {e}")
        raise

# =====================================================
# Helper: Detect Dataset Folder
# FIX 3: Subfolder tetap di dalam "bronze/" agar path konsisten
# dengan s3a://lakehouse/bronze/... yang dibaca Spark
# =====================================================

def detect_dataset_folder(filename: str) -> str:
    name = filename.lower()

    if "temperature" in name:
        return "bronze/temperature"
    if "sales" in name:
        return "bronze/sales"
    if "mbkm" in name:
        return "bronze/mbkm"
    if "prasarana" in name:
        return "bronze/prasarana"

    return "bronze/general"

# =====================================================
# Helper: Detect Iceberg table name (align with spark/jobs/bronze_to_silver.py)
# =====================================================

def detect_table_name(object_name: str) -> str:
    parts = object_name.replace("\\", "/").split("/")

    if len(parts) >= 2:
        subfolder = parts[1].lower()
        known_subfolders = {"mbkm", "prasarana", "temperature", "sales", "general"}
        if subfolder in known_subfolders and subfolder != "general":
            return subfolder

    filename = parts[-1]
    if len(filename) > 16 and filename[8] == "_" and filename[15] == "_":
        filename = filename[16:]

    table = os.path.splitext(filename)[0].lower()
    table = "".join(c if c.isalnum() else "_" for c in table)
    table = table[:50] if table else "uploaded_data"
    return table or "uploaded_data"

# =====================================================
# Helper: Trigger Airflow DAG
# FIX 4: Kirim file_path lengkap via conf agar Spark job
# bisa membaca file yang tepat secara dinamis
# =====================================================

def trigger_airflow(object_name: str, table_name: str) -> bool:
    url = f"{AIRFLOW_URL}/api/v1/dags/{DAG_ID}/dagRuns"

    payload = {
        "conf": {
            # Path relatif dari root bucket, digunakan oleh Spark job
            # Spark akan baca: s3a://lakehouse/<file_path>
            "file_path": object_name,
            "bucket": BUCKET_NAME,
            "table_name": table_name,
            "silver_table": f"lakehouse.silver.{table_name}",
            "triggered_at": str(datetime.now())
        }
    }

    try:
        response = requests.post(
            url,
            auth=(AIRFLOW_USERNAME, AIRFLOW_PASSWORD),
            json=payload,
            timeout=10
        )

        if response.status_code in [200, 201]:
            logger.info(
                f"Airflow DAG '{DAG_ID}' berhasil di-trigger "
                f"untuk file: {object_name}"
            )
            return True
        else:
            logger.warning(
                f"Airflow response {response.status_code}: {response.text}"
            )
            return False

    except requests.exceptions.ConnectionError:
        logger.error(
            f"Tidak bisa terhubung ke Airflow di {AIRFLOW_URL}. "
            f"Pastikan airflow-webserver berjalan."
        )
        return False
    except requests.exceptions.Timeout:
        logger.error("Timeout saat trigger Airflow (>10s)")
        return False
    except Exception as e:
        logger.error(f"Gagal trigger Airflow: {e}")
        return False

# =====================================================
# Upload Portal UI
# =====================================================

@app.get("/", response_class=HTMLResponse)
def portal() -> str:
    return """
    <!doctype html>
    <html>
      <head>
        <meta charset="utf-8">
        <title>Lakehouse Upload Portal</title>
        <style>
          :root {
            --bg: #f4efe6;
            --card: #fffaf2;
            --ink: #1f1b16;
            --accent: #0d6b5c;
            --muted: #7a6f63;
            --border: #d9cbb9;
          }
          body {
            margin: 0;
            font-family: Georgia, "Times New Roman", serif;
            background:
              radial-gradient(circle at top left, #efe1c9 0, transparent 30%),
              linear-gradient(135deg, #f4efe6, #e8dcc8);
            color: var(--ink);
            min-height: 100vh;
            display: grid;
            place-items: center;
            padding: 24px;
          }
          .card {
            width: min(720px, 100%);
            background: var(--card);
            border: 1px solid var(--border);
            border-radius: 20px;
            box-shadow: 0 24px 60px rgba(31, 27, 22, 0.12);
            padding: 28px;
          }
          h1 { margin: 0 0 8px; font-size: 2rem; }
          p { color: var(--muted); line-height: 1.5; }
          form { display: grid; gap: 16px; margin-top: 20px; }
          input[type=file] {
            border: 1px dashed var(--border);
            border-radius: 14px;
            padding: 18px;
            background: white;
          }
          button {
            border: 0;
            border-radius: 14px;
            padding: 14px 18px;
            background: var(--accent);
            color: white;
            font-size: 1rem;
            cursor: pointer;
          }
          pre {
            background: #1f1b16;
            color: #f9f4ec;
            border-radius: 14px;
            padding: 16px;
            overflow: auto;
            min-height: 120px;
          }
        </style>
      </head>
      <body>
        <div class="card">
          <h1>Lakehouse Upload Portal</h1>
          <p>Upload data ke Bronze layer, trigger Airflow DAG, lalu lanjut ke Silver Iceberg dan benchmark AQE.</p>
          <form id="upload-form">
            <input id="file" name="file" type="file" accept=".csv,.json,.parquet" required />
            <button type="submit">Upload dan Trigger Pipeline</button>
          </form>
          <pre id="result">Menunggu upload...</pre>
        </div>
        <script>
          const form = document.getElementById("upload-form");
          const result = document.getElementById("result");
          form.addEventListener("submit", async (event) => {
            event.preventDefault();
            const fileInput = document.getElementById("file");
            if (!fileInput.files.length) {
              result.textContent = "Pilih file terlebih dahulu.";
              return;
            }
            const body = new FormData();
            body.append("file", fileInput.files[0]);
            result.textContent = "Mengupload file dan memicu Airflow...";
            const response = await fetch("/upload", { method: "POST", body });
            const payload = await response.json();
            result.textContent = JSON.stringify(payload, null, 2);
          });
        </script>
      </body>
    </html>
    """

# =====================================================
# Health Check Endpoint
# =====================================================

@app.get("/health")
def health():
    # Cek koneksi MinIO sekaligus
    minio_ok = True
    try:
        client.bucket_exists(BUCKET_NAME)
    except Exception:
        minio_ok = False

    return {
        "status": "ok",
        "service": "upload-api",
        "version": "1.1",
        "minio_reachable": minio_ok,
        "dag_id": DAG_ID,
        "bucket": BUCKET_NAME,
        "time": str(datetime.now())
    }

# =====================================================
# Upload Endpoint
# =====================================================

@app.post("/upload")
async def upload_file(file: UploadFile = File(...)):
    try:
        logger.info(f"Menerima file: {file.filename}")

        # Validasi ekstensi — hanya terima CSV untuk sekarang
        allowed_extensions = {".csv", ".parquet", ".json"}
        ext = os.path.splitext(file.filename)[-1].lower()
        if ext not in allowed_extensions:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Tipe file '{ext}' tidak didukung. "
                    f"Gunakan: {', '.join(allowed_extensions)}"
                )
            )

        # Pastikan bucket ada
        ensure_bucket(BUCKET_NAME)

        # Upload besar: jangan baca seluruh file ke memory.
        # Gunakan file stream (SpooledTemporaryFile) + multipart upload MinIO.
        if not file.file:
            raise HTTPException(status_code=400, detail="File tidak valid")

        total_size = None
        try:
            file.file.seek(0, os.SEEK_END)
            total_size = file.file.tell()
            file.file.seek(0)
        except Exception:
            # Fallback untuk stream yang tidak support seek/tell.
            pass

        if total_size is not None and total_size <= 0:
            raise HTTPException(
                status_code=400,
                detail="File kosong, tidak bisa diproses"
            )

        # Tentukan folder tujuan di dalam bucket
        dataset_folder = detect_dataset_folder(file.filename)

        # Buat object path dengan timestamp untuk menghindari overwrite
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        object_name = f"{dataset_folder}/{timestamp}_{file.filename}"
        table_name = detect_table_name(object_name)

        # Upload ke MinIO
        # Hasil: s3a://lakehouse/bronze/<subfolder>/<timestamp>_<filename>
        client.put_object(
            BUCKET_NAME,
            object_name,
            data=file.file,
            length=total_size if total_size is not None else -1,
            part_size=16 * 1024 * 1024,
            content_type=file.content_type or "application/octet-stream",
        )

        logger.info(
            f"File berhasil diupload: "
            f"s3a://{BUCKET_NAME}/{object_name}"
        )

        # Trigger Airflow DAG dengan file_path di conf
        airflow_triggered = trigger_airflow(object_name, table_name)

        return {
            "status": "success",
            "bucket": BUCKET_NAME,
            "file": object_name,
            "full_path": f"s3a://{BUCKET_NAME}/{object_name}",
            "bytes": total_size,
            "silver_table": f"lakehouse.silver.{table_name}",
            "airflow_triggered": airflow_triggered,
            "dag_id": DAG_ID,
            "message": (
                "Upload berhasil dan Airflow DAG di-trigger"
                if airflow_triggered
                else "Upload berhasil, tapi Airflow trigger gagal — "
                     "cek log untuk detail"
            )
        }

    except HTTPException:
        raise
    except S3Error as e:
        logger.error(f"MinIO error: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Gagal upload ke MinIO: {str(e)}"
        )
    except Exception as e:
        logger.error(f"Error tidak terduga: {e}")
        raise HTTPException(
            status_code=500,
            detail=str(e)
        )
