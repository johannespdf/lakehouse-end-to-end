import sys
import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, input_file_name
from pyspark.sql.utils import AnalysisException

# =====================================================
# Logging Configuration
# =====================================================
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# =====================================================
# Argument Parsing
# FIX 1: Baca file_path dari sys.argv yang dikirim
# oleh Airflow via application_args di SparkSubmitOperator
# Format: bronze_to_silver.py <file_path>
# Contoh: bronze_to_silver.py bronze/mbkm/20250101_120000_data.csv
# =====================================================

if len(sys.argv) < 2 or not sys.argv[1].strip():
    logger.error("ERROR: file_path argument wajib diisi")
    logger.error("Usage: bronze_to_silver.py <file_path>")
    logger.error("Contoh: bronze_to_silver.py bronze/general/20250101_data.csv")
    sys.exit(1)

file_path = sys.argv[1].strip()
bucket = sys.argv[2].strip() if len(sys.argv) > 2 else "lakehouse"
table_name_override = sys.argv[3].strip() if len(sys.argv) > 3 else ""

# Path lengkap S3: s3a://lakehouse/bronze/...
full_s3_path = f"s3a://{bucket}/{file_path}"

logger.info(f"File yang akan diproses: {full_s3_path}")

spark = None

try:
    # =====================================================
    # Spark Session
    # FIX 2: Hapus konfigurasi spark_catalog yang konflik
    # dengan catalog "lakehouse" yang diinjek oleh DAG.
    # Semua konfigurasi Iceberg & MinIO sudah dihandle
    # oleh COMMON_CONF di airflow DAG via spark-submit.
    # =====================================================

    spark = (
        SparkSession.builder
        .appName(f"Bronze to Silver: {file_path}")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    logger.info("✓ Spark session created")

    # =====================================================
    # Helper: Deteksi tipe file dan baca dengan benar
    # =====================================================

    def read_file(path: str):
        ext = os.path.splitext(path.split("?")[0])[-1].lower()

        logger.info(f"Ekstensi file terdeteksi: '{ext}'")

        if ext == ".csv":
            return (
                spark.read
                .option("header", "true")
                .option("inferSchema", "true")
                .option("multiLine", "true")
                .option("escape", '"')
                .csv(path)
            )
        elif ext == ".parquet":
            return spark.read.parquet(path)
        elif ext == ".json":
            return spark.read.option("multiLine", "true").json(path)
        else:
            # Fallback: coba baca sebagai CSV
            logger.warning(f"Ekstensi '{ext}' tidak dikenal, mencoba baca sebagai CSV")
            return (
                spark.read
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(path)
            )

    # =====================================================
    # Helper: Deteksi nama tabel Silver dari path file
    # Contoh: "bronze/mbkm/20250101_data_mbkm.csv" → "mbkm"
    #         "bronze/prasarana/20250101_prasarana.csv" → "prasarana"
    #         "bronze/general/20250101_unknown.csv" → "uploaded_data"
    # =====================================================

    def detect_table_name(path: str) -> str:
        parts = path.replace("\\", "/").split("/")

        # Cek subfolder (index 1 setelah "bronze/")
        if len(parts) >= 2:
            subfolder = parts[1].lower()
            known_subfolders = {
                "mbkm", "prasarana", "temperature", "sales", "general"
            }
            if subfolder in known_subfolders:
                return subfolder

        # Fallback: ambil dari nama file, buang timestamp prefix
        filename = parts[-1]
        # Buang timestamp format YYYYMMDD_HHMMSS_ di awal
        if len(filename) > 16 and filename[8] == "_" and filename[15] == "_":
            filename = filename[16:]
        # Buang ekstensi
        table_name = os.path.splitext(filename)[0].lower()
        # Bersihkan karakter non-alphanumeric
        table_name = "".join(c if c.isalnum() else "_" for c in table_name)
        # Batasi panjang
        table_name = table_name[:50] if table_name else "uploaded_data"

        return table_name if table_name else "uploaded_data"

    # =====================================================
    # Main Pipeline: Bronze → Silver
    # =====================================================

    logger.info("="*50)
    logger.info("[STEP 1] Membaca data dari Bronze...")
    logger.info("="*50)

    df_raw = read_file(full_s3_path)
    logger.info(f"✓ File berhasil dibaca dari MinIO")

    row_count_raw = df_raw.count()
    col_count = len(df_raw.columns)

    logger.info(f"Data berhasil dibaca:")
    logger.info(f"  - Jumlah baris  : {row_count_raw:,}")
    logger.info(f"  - Jumlah kolom  : {col_count}")
    logger.info(f"Schema:")
    df_raw.printSchema()

    if row_count_raw == 0:
        logger.warning("File kosong, tidak ada data untuk diproses. Pipeline berhenti.")
        logger.info("✓ Job completed (empty file)")
        sys.exit(0)

    # =====================================================
    # Cleaning: Hapus baris yang semua kolomnya null
    # FIX 3: Ganti dropna() total dengan pendekatan yang
    # lebih toleran — hanya buang baris yang benar-benar kosong
    # =====================================================

    logger.info("="*50)
    logger.info("[STEP 2] Cleaning data...")
    logger.info("="*50)

    # Hitung kolom wajib (non-null threshold: minimal 50% kolom terisi)
    threshold = max(1, col_count // 2)

    df_clean = df_raw.dropna(thresh=threshold)

    row_count_clean = df_clean.count()
    dropped = row_count_raw - row_count_clean

    logger.info(f"Baris sebelum cleaning : {row_count_raw:,}")
    logger.info(f"Baris setelah cleaning : {row_count_clean:,}")
    logger.info(f"Baris yang dihapus     : {dropped:,} ({dropped/row_count_raw*100:.1f}%)")

    if row_count_clean == 0:
        logger.warning("Semua baris terhapus setelah cleaning. Periksa kualitas data di file sumber.")
        logger.info("✓ Job completed (all rows cleaned)")
        sys.exit(0)

    # =====================================================
    # FIX 4: Tulis ke Iceberg Silver dengan catalog "lakehouse"
    # (konsisten dengan COMMON_CONF di DAG)
    # Sebelumnya: spark_catalog.silver → mismatch catalog
    # Sekarang  : lakehouse.silver → sesuai konfigurasi DAG
    # =====================================================

    table_name = table_name_override or detect_table_name(file_path)
    iceberg_table = f"lakehouse.silver.{table_name}"

    logger.info("="*50)
    logger.info("[STEP 3] Menulis ke Iceberg Silver...")
    logger.info("="*50)
    logger.info(f"Target tabel: {iceberg_table}")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")

    df_clean.write \
        .format("iceberg") \
        .mode("append") \
        .option("write.format.default", "parquet") \
        .saveAsTable(iceberg_table)

    logger.info(f"✓ Berhasil menulis {row_count_clean:,} baris ke {iceberg_table}")

    # =====================================================
    # Summary
    # =====================================================

    logger.info("="*50)
    logger.info("✓ PIPELINE SELESAI")
    logger.info("="*50)
    logger.info(f"  Source      : {full_s3_path}")
    logger.info(f"  Target      : {iceberg_table}")
    logger.info(f"  Baris masuk : {row_count_raw:,}")
    logger.info(f"  Baris clean : {row_count_clean:,}")
    logger.info(f"  Dropped     : {dropped:,}")
    logger.info("="*50)

    logger.info("✓ SUCCESS: Bronze to Silver job completed")
    sys.exit(0)  # Explicit success exit code

except AnalysisException as e:
    logger.error(f"✗ Gagal membaca file dari MinIO: {e}")
    logger.error(f"Pastikan file ada di: {full_s3_path}")
    sys.exit(1)
    
except Exception as e:
    logger.error(f"✗ ERROR in bronze_to_silver: {e}", exc_info=True)
    sys.exit(1)  # Explicit failure exit code

finally:
    if spark:
        try:
            logger.info("Closing Spark session...")
            spark.stop()
            logger.info("✓ Spark session closed")
        except Exception as e:
            logger.error(f"Error closing Spark session: {e}")
