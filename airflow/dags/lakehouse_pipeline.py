import os
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import ShortCircuitOperator
from airflow.utils.trigger_rule import TriggerRule

COMMON_JARS = ",".join(
    [
        "/opt/lakehouse/jars/hadoop-aws-3.4.1.jar",
        "/opt/lakehouse/jars/bundle-2.29.38.jar",
        "/opt/lakehouse/jars/iceberg-spark-runtime-4.0_2.13-1.10.1.jar",
    ]
)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "lakehouse")

COMMON_CONF = {
    "spark.master": "spark://spark-master:7077",
    "spark.hadoop.fs.s3a.endpoint": MINIO_ENDPOINT,
    "spark.hadoop.fs.s3a.access.key": MINIO_ACCESS_KEY,
    "spark.hadoop.fs.s3a.secret.key": MINIO_SECRET_KEY,
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.lakehouse.type": "hadoop",
    "spark.sql.catalog.lakehouse.warehouse": f"s3a://{MINIO_BUCKET}/warehouse/",
}


def spark_submit_command(application: str, application_args: list[str] | None = None) -> str:
    conf_args = " ".join(
        f'--conf "{key}={value}"' for key, value in COMMON_CONF.items()
    )
    jars_arg = f'--jars "{COMMON_JARS}"'
    app_args = " ".join(f'"{arg}"' for arg in (application_args or []))
    return " ".join(
        part for part in [
            "/opt/spark/bin/spark-submit",
            "--master spark://spark-master:7077",
            conf_args,
            jars_arg,
            application,
            app_args,
        ] if part
    )


def is_upload_run(dag_run=None, **_) -> bool:
    return bool(dag_run and getattr(dag_run, "conf", None) and dag_run.conf.get("file_path"))


def is_scheduled_run(dag_run=None, **_) -> bool:
    return not is_upload_run(dag_run=dag_run)


with DAG(
    dag_id="lakehouse_local_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["lakehouse", "spark", "iceberg", "aqe"],
    render_template_as_native_obj=True,
) as dag:

    start = EmptyOperator(task_id="start")

    scheduled_run = ShortCircuitOperator(task_id="scheduled_run", python_callable=is_scheduled_run)
    upload_run = ShortCircuitOperator(task_id="upload_run", python_callable=is_upload_run)

    ingest_to_bronze = BashOperator(
        task_id="ingest_to_bronze",
        bash_command=spark_submit_command(
            "/opt/lakehouse/spark/jobs/ingest_to_bronze.py",
            ["--output", f"s3a://{MINIO_BUCKET}/bronze/orders"],
        ),
    )

    upload_to_silver_iceberg = BashOperator(
        task_id="upload_to_silver_iceberg",
        bash_command=spark_submit_command(
            "/opt/lakehouse/spark/jobs/bronze_to_silver.py",
            [
                "{{ (dag_run.conf or {}).get('file_path') }}",
                "{{ (dag_run.conf or {}).get('bucket', '" + MINIO_BUCKET + "') }}",
                "{{ (dag_run.conf or {}).get('table_name', 'uploaded_data') }}",
            ],
        ),
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=spark_submit_command(
            "/opt/lakehouse/spark/jobs/silver_to_gold.py",
            [
                "--silver-table",
                "{{ (dag_run.conf or {}).get('silver_table', 'lakehouse.silver.' ~ (dag_run.conf or {}).get('table_name', 'uploaded_data')) }}",
                "--gold-table",
                "lakehouse.gold.daily_sales",
            ],
        ),
    )

    transform_to_silver_gold = BashOperator(
        task_id="transform_to_silver_gold",
        bash_command=spark_submit_command("/opt/lakehouse/spark/jobs/transform_to_silver_gold.py"),
    )

    backup_to_hdfs = BashOperator(
        task_id="backup_to_hdfs",
        bash_command=spark_submit_command("/opt/lakehouse/spark/jobs/backup_to_hdfs.py"),
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    benchmark_aqe = BashOperator(
        task_id="benchmark_aqe",
        bash_command=spark_submit_command(
            "/opt/lakehouse/spark/jobs/benchmark_aqe.py",
            [
                "--silver-table",
                "{{ (dag_run.conf or {}).get('silver_table', 'lakehouse.silver.orders') }}",
            ],
        ),
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    start >> [scheduled_run, upload_run]

    scheduled_run >> ingest_to_bronze >> transform_to_silver_gold >> backup_to_hdfs >> benchmark_aqe
    upload_run >> upload_to_silver_iceberg >> silver_to_gold >> backup_to_hdfs >> benchmark_aqe
