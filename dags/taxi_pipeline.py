import os
import pendulum

from datetime import timedelta
from airflow.sdk import DAG, Param
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

# Project configuration
PROJECT_DIR = os.environ.get("AIRFLOW_PROJ_DIR")

if not PROJECT_DIR or not os.path.isabs(PROJECT_DIR):
    raise ValueError(
        "AIRFLOW_PROJ_DIR must be set to an absolute host path."
    )
SPARK_IMAGE = "apache/spark:4.1.0"

# Retry configuration
default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5)
}

# Processing month
PROCESSING_MONTH = (
    "{{ params.month or "
    "('2025-01' if dag_run.run_type == 'manual' "
    "else data_interval_end.subtract(months=3).strftime('%Y-%m')) }}"
)

# Project directories
mounts = [
    Mount(
        source=f"{PROJECT_DIR}/scripts",
        target="/opt/project/scripts",
        type="bind"
    ),
    Mount(
        source=f"{PROJECT_DIR}/data",
        target="/opt/project/data",
        type="bind"
    ),
    Mount(
        source=f"{PROJECT_DIR}/sql",
        target="/opt/project/sql",
        type="bind"
    ),
    Mount(
        source=f"{PROJECT_DIR}/warehouse",
        target="/opt/spark/warehouse",
        type="bind"
    )
]

# Iceberg configuration
iceberg_options = [
    "--packages",
    "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0",

    "--conf",
    "spark.jars.ivy=/tmp/.ivy2",

    "--conf",
    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",

    "--conf",
    "spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog",

    "--conf",
    "spark.sql.catalog.local.type=hadoop",

    "--conf",
    "spark.sql.catalog.local.warehouse=file:///opt/spark/warehouse"
]

# Common Docker settings
docker_options = {
    "image": SPARK_IMAGE,
    "docker_url": "unix://var/run/docker.sock",
    "mounts": mounts,
    "mount_tmp_dir": False,
    "auto_remove": "force",
    "do_xcom_push": False
}

# Define DAG
with DAG(
    dag_id="taxi_pipeline",
    description="Monthly NYC Yellow Taxi Data Pipeline",

    default_args=default_args,

    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),

    schedule="0 0 15 * *",

    catchup=False,

    max_active_runs=1,

    params={
        "month": Param(
            default=None,
            type=["null", "string"],
            pattern=r"^[0-9]{4}-(0[1-9]|1[0-2])$",
            description="Processing month in YYYY-MM format"
        )
    },

    tags=["taxi", "spark", "iceberg"]

) as dag:

    # Task 1: Download raw data
    download_data = DockerOperator(
        task_id="download_data",
        command=[
            "python3",
            "/opt/project/scripts/download_data.py",
            PROCESSING_MONTH
        ],
        user="0:0",
        **docker_options
    )

    # Task 2: Clean data
    clean_data = DockerOperator(
        task_id="clean_data",
        command=[
            "/opt/spark/bin/spark-submit",
            "/opt/project/scripts/clean_data.py",
            PROCESSING_MONTH
        ],
        **docker_options
    )

    # Task 3: Load data into Iceberg
    load_iceberg = DockerOperator(
        task_id="load_iceberg",
        command=[
            "/opt/spark/bin/spark-submit",
            *iceberg_options,
            "/opt/project/scripts/load_iceberg.py",
            PROCESSING_MONTH
        ],
        **docker_options
    )

    # Task 4: Daily analytics
    daily_analytics = DockerOperator(
        task_id="daily_analytics",
        command=[
            "/opt/spark/bin/spark-sql",
            *iceberg_options,
            "--define",
            f"processing_month={PROCESSING_MONTH}",
            "-f",
            "/opt/project/sql/daily_analytics.sql"
        ],
        **docker_options
    )

    # Task dependencies
    download_data >> clean_data >> load_iceberg >> daily_analytics