# NYC Yellow Taxi Data Pipeline

[![Apache
Airflow](https://img.shields.io/badge/Apache%20Airflow-3.3.2-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Apache
Spark](https://img.shields.io/badge/Apache%20Spark-4.1.0-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache
Iceberg](https://img.shields.io/badge/Apache%20Iceberg-1.12.0-2D6A4F)](https://iceberg.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)

An automated monthly data pipeline for NYC Yellow Taxi trip records. The
project downloads monthly Parquet files, validates and cleans records
with PySpark, stores valid data in an Apache Iceberg table, and runs
daily analytics with Spark SQL.

**Project context:** Developed as a hands-on project during Hamrah
Academy's Data Engineering Bootcamp 2.

## Project Overview

The pipeline is orchestrated by Apache Airflow. Each processing stage
runs in a short-lived Docker container through `DockerOperator`, while
source files, intermediate outputs, and the Iceberg warehouse are
persisted through host bind mounts.

The workflow is designed to support both scheduled monthly processing
and manual reprocessing of a selected month. Reprocessing replaces only
the selected month in the Iceberg table and validates that records
belonging to other months remain unchanged.

## Architecture

``` mermaid
flowchart TD
    A[NYC TLC Yellow Taxi<br/>Monthly Parquet] --> B[Airflow DAG: taxi_pipeline]
    B --> C[download_data]
    C --> D[clean_data<br/>PySpark]
    D --> E{Data Quality Split}
    E --> F[Valid Parquet]
    E --> G[Rejected Parquet<br/>with rejection reason]
    F --> H[load_iceberg<br/>PySpark + Iceberg]
    H --> I[(Apache Iceberg<br/>local.taxi.trips)]
    I --> J[daily_analytics<br/>Spark SQL]
    J --> K[Daily trip count<br/>Average trip duration]

    B -. orchestration .-> C
    B -. orchestration .-> D
    B -. orchestration .-> H
    B -. orchestration .-> J
```

### Pipeline stages

  -----------------------------------------------------------------------
  Stage                   Component               Responsibility
  ----------------------- ----------------------- -----------------------
  1\. Download            Python                  Downloads the selected
                                                  month's TLC Parquet
                                                  file and keeps an
                                                  existing non-empty raw
                                                  file for reprocessing.

  2\. Clean               PySpark                 Calculates trip
                                                  duration, validates
                                                  records, and separates
                                                  valid and rejected
                                                  rows.

  3\. Load                PySpark + Apache        Writes valid records to
                          Iceberg                 a month-partitioned
                                                  Iceberg table,
                                                  replacing only the
                                                  selected month.

  4\. Analytics           Spark SQL               Calculates daily trip
                                                  counts and average trip
                                                  duration for the
                                                  selected month.
  -----------------------------------------------------------------------

Airflow manages scheduling, task dependencies, logs, and retries. Spark
performs the data processing in Docker containers.

## Technology Stack

  -------------------------------------------------------------------------------------
  Technology                                              Version Purpose
  --------------------- ----------------------------------------- ---------------------
  Apache Airflow                                            3.3.2 Workflow
                                                                  orchestration and
                                                                  scheduling

  Airflow Docker                                            4.5.9 Running Spark
  Provider                                                        containers with
                                                                  `DockerOperator`

  Apache Spark /                                            4.1.0 Distributed data
  PySpark                                                         processing engine

  Apache Iceberg                                           1.12.0 Table format and
                                                                  table metadata

  Iceberg Spark Runtime   `iceberg-spark-runtime-4.1_2.13:1.12.0` Spark--Iceberg
                                                                  integration

  Iceberg Catalog                                  Hadoop Catalog File-system-based
                                                                  table catalog

  Docker Engine                 29.10.0 (development environment) Container runtime

  Docker Compose                  5.7.1 (development environment) Multi-container
                                                                  orchestration

  PostgreSQL                                                   16 Airflow metadata
                                                                  database

  Redis                                                       7.2 Celery message broker

  Java                           21.0.9 (development environment) Spark runtime

  Scala                         2.13.17 (development environment) Spark/Iceberg runtime
                                                                  compatibility

  Python                                    Airflow image runtime DAG and utility
                                                                  scripts
  -------------------------------------------------------------------------------------

> Docker Engine, Docker Compose, Java, and Scala versions above describe
> the development environment; they are not all independently pinned by
> this repository.

## Data Source

The pipeline uses the **NYC TLC Yellow Taxi Trip Records** published by
the New York City Taxi and Limousine Commission.

-   Source: [NYC TLC Trip Record
    Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
-   File naming convention: `yellow_tripdata_YYYY-MM.parquet`
-   Download pattern:
    `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet`

Raw data is downloaded at runtime and is intentionally not committed to
this repository.

## Repository Structure

``` text
airflow-taxi-data-pipeline/
├── dags/
│   └── taxi_pipeline.py
├── scripts/
│   ├── download_data.py
│   ├── inspect_data.py
│   ├── clean_data.py
│   └── load_iceberg.py
├── sql/
│   └── daily_analytics.sql
├── data/
│   ├── raw/
│   ├── processed/
│   └── rejected/
├── warehouse/
├── config/
├── logs/
├── plugins/
├── Dockerfile
├── requirements.txt
├── docker-compose.yaml
├── .dockerignore
├── .gitignore
├── .env.example
└── README.md
```

### Data locations

  -------------------------------------------------------------------------------
  Path                                        Description
  ------------------------------------------- -----------------------------------
  `data/raw/`                                 Original monthly TLC Parquet files

  `data/processed/yellow_tripdata_YYYY-MM/`   Validated records for the selected
                                              month

  `data/rejected/yellow_tripdata_YYYY-MM/`    Rejected records, including a
                                              `rejection_reason` column

  `warehouse/taxi/trips/`                     Iceberg table data and metadata

  `logs/`                                     Airflow task and scheduler logs
  -------------------------------------------------------------------------------

Iceberg table: `local.taxi.trips`\
Warehouse path inside the Spark container: `file:///opt/spark/warehouse`

The `data/`, `logs/`, and `warehouse/` directories are excluded from Git
except for `.gitkeep` placeholders. They are populated during execution.

## Airflow DAG

The DAG is named `taxi_pipeline` and contains four tasks:

``` text
download_data
      |
      v
  clean_data
      |
      v
  load_iceberg
      |
      v
daily_analytics
```

### Scheduling

-   Cron schedule: `0 0 15 * *` (00:00 UTC on the 15th day of each
    month).
-   `catchup=False` prevents Airflow from creating every historical
    scheduled run.
-   `max_active_runs=1` allows only one DAG run at a time.
-   Each task has two retries with a five-minute delay.

For scheduled runs, the processing month is calculated as three months
before `data_interval_end`, accounting for the publication delay of the
source dataset. For example, the scheduled run on November 15, 2026
processes August 2026.

For manual runs, the `month` parameter accepts `YYYY-MM`. If omitted,
the manual-run default is `2025-01`.

## Data Processing Details

### 1. Download

`scripts/download_data.py`

-   Validates the requested month.
-   Downloads the corresponding TLC Parquet file.
-   Skips downloading when a non-empty raw file already exists.
-   Downloads to a temporary `.part` file and renames it after
    successful completion.
-   Retains raw data so the same month can be processed again without
    downloading it again.

### 2. Cleaning and validation

`scripts/clean_data.py`

PySpark reads the raw Parquet file and calculates
`trip_duration_minutes` from pickup and drop-off timestamps.

A record is rejected when one or more of the following conditions apply:

-   Pickup timestamp is missing.
-   Drop-off timestamp is missing.
-   Pickup timestamp falls outside the selected month.
-   Trip duration is zero or negative.

The script writes valid and rejected records to separate Parquet
directories. Rejected records include a `rejection_reason` column.

Data-quality checks verify that:

-   `total_count == valid_count + rejected_count`
-   The number of rows written to the valid output equals the valid
    count.
-   The number of rows written to the rejected output equals the
    rejected count.

### 3. Iceberg loading

`scripts/load_iceberg.py`

Valid records are loaded into `local.taxi.trips`.

Key implementation details:

-   The table is partitioned by month using
    `months(tpep_pickup_datetime)`.
-   The script checks the incoming records belong to the requested
    month.
-   Incoming columns are aligned with the target table schema.
-   Extra input columns are reported and excluded from the target table
    write.
-   Missing target columns cause the task to fail.
-   The selected month is replaced using a conditional Iceberg
    overwrite.
-   Counts are checked before and after the write to verify that the
    selected month's record count matches the input and records from
    other months remain unchanged.

This makes month-level reprocessing repeatable without replacing the
full table.

### 4. Daily analytics

`sql/daily_analytics.sql`

Spark SQL reads the Iceberg table and filters records to the selected
month. It produces one row per day with valid trips:

  -----------------------------------------------------------------------
  Column                              Description
  ----------------------------------- -----------------------------------
  `trip_date`                         Pickup date

  `trip_count`                        Number of valid trips

  `avg_duration_minutes`              Average trip duration in minutes,
                                      rounded to two decimal places
  -----------------------------------------------------------------------

The query output is printed in the `daily_analytics` task logs.

## Reproducibility and Reliability

The project includes several safeguards:

-   Airflow retries failed tasks twice, waiting five minutes between
    attempts.
-   Downloading through a temporary file avoids treating an incomplete
    download as the final raw file.
-   Raw monthly files are retained for reprocessing.
-   Processed valid and rejected outputs are overwritten for the
    selected month.
-   Iceberg overwrites are scoped to the selected month.
-   Record-count assertions validate cleaning and loading results.
-   Other months' record counts are checked before and after a
    selected-month overwrite.

## Test Results

The following values were recorded during project execution:

  -----------------------------------------------------------------------
  Metric                                                  Recorded result
  ------------------------------ ----------------------------------------
  Raw records --- January 2025                                  3,475,226

  Valid records --- January 2025                                3,473,153

  Rejected records --- January                                      2,073
  2025                           

  January 2025 records after                                    3,473,153
  reprocessing                   

  August 2026 records retained                                  3,293,516
  after reprocessing January     

  Total records in Iceberg after                            **6,766,669**
  both months were loaded        

  Daily analytics rows ---                                             31
  January 2025                   

  Final January 2025 SQL query                              4.342 seconds
  execution time                 
  -----------------------------------------------------------------------

### Sample daily analytics output

  trip_date      trip_count   avg_duration_minutes
  ------------ ------------ ----------------------
  2025-01-02         84,795                  16.78
  2025-01-03         91,215                  15.94
  2025-01-04         97,763                  14.99

The recorded tests confirmed successful pipeline execution, scheduling,
retries, month-level reprocessing, preservation of other months' record
counts, and no increase in the selected month's record count after
reprocessing.

> The project verified record counts and selected-month overwrite
> behavior. A complete row-by-row comparison of all daily analytical
> values before and after reprocessing was not performed.

## Setup and Execution

### Prerequisites

-   Linux host
-   Docker Engine and Docker Compose plugin
-   Permission to run Docker commands
-   Internet access to download Docker images, TLC data, and the Iceberg
    Spark Runtime from Maven Central
-   Sufficient disk space for Parquet files and the Iceberg warehouse

### 1. Clone the repository

``` bash
git clone https://github.com/SaniaSayari/airflow-taxi-data-pipeline.git
cd airflow-taxi-data-pipeline
```

### 2. Create the local environment file

``` bash
cp .env.example .env
```

Set the following values in `.env`:

  -------------------------------------------------------------------------
  Variable                            Required value
  ----------------------------------- -------------------------------------
  `AIRFLOW_UID`                       Host user ID; get it with `id -u`

  `AIRFLOW_PROJ_DIR`                  Absolute path to this repository; get
                                      it with `pwd`

  `DOCKER_GID`                        Docker socket group ID; get it with
                                      `stat -c '%g' /var/run/docker.sock`

  `FERNET_KEY`                        A newly generated Fernet key

  `AIRFLOW__API_AUTH__JWT_SECRET`     A unique random secret

  `_AIRFLOW_WWW_USER_USERNAME`        Airflow web user name

  `_AIRFLOW_WWW_USER_PASSWORD`        A strong, unique Airflow web password
  -------------------------------------------------------------------------

Generate a Fernet key and a random JWT secret with:

``` bash
python3 -c "import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"
openssl rand -hex 32
```

Do not commit `.env` or share its secrets. `.env.example` contains
placeholders only.

### 3. Prepare directories and permissions

``` bash
mkdir -p dags logs plugins config data/raw data/processed data/rejected warehouse
```

The Spark container uses UID `185` in the development setup. On a fresh
Linux host, make the output and warehouse directories writable by that
UID's group:

``` bash
sudo chgrp 185 data/processed data/rejected warehouse
sudo chmod 2775 data/processed data/rejected warehouse
```

If raw Parquet files have restrictive permissions, ensure the Spark
container can read them.

The Airflow worker also needs access to `/var/run/docker.sock` to launch
Spark containers. The `DOCKER_GID` value must match the Docker socket
group ID on the host.

> **Security note:** Access to the Docker socket grants extensive
> control over the host. This setup is intended for a controlled
> learning environment. Review the security model before using it on a
> shared or production server.

### 4. Validate and build the Airflow image

The repository extends the official Airflow image to install the pinned
Docker Provider dependency.

``` bash
docker compose config --quiet
docker compose build
```

### 5. Initialize and start Airflow

``` bash
docker compose up airflow-init
docker compose up -d
docker compose ps
```

Open the Airflow UI:

``` text
http://localhost:8080
```

Sign in using the username and password configured in `.env`.

### 6. Run the pipeline

1.  Open the `taxi_pipeline` DAG in the Airflow UI.
2.  Enable the DAG if it is paused.
3.  Trigger a manual run.
4.  Set the `month` parameter to a value such as `2025-01`.
5.  Monitor task states in Graph or Grid view and inspect task logs.

To inspect DAG import errors:

``` bash
docker compose exec airflow-worker airflow dags list-import-errors
```

### 7. Reprocess a month

Trigger the DAG again with the same `month` parameter. The raw file is
reused when it already exists and is non-empty; the processed outputs
are regenerated, and only the selected month is overwritten in Iceberg.

### 8. Stop the services

After active runs have finished:

``` bash
docker compose stop
```

This stops the services without deleting containers, data, or Airflow
metadata volumes. Avoid `docker compose down -v` when you want to
preserve the metadata database and execution history.

## Design Decisions

### Spark in Docker containers

Spark runs in short-lived Docker containers launched by Airflow's
`DockerOperator`. This keeps Spark runtime dependencies separate from
the Airflow services and avoids requiring a direct Spark installation on
the host.

### Hadoop Catalog

The project uses Iceberg's Hadoop Catalog because it does not require a
separate catalog service for this single-host learning environment. Its
local warehouse design is simple to operate, but it is not a substitute
for a shared catalog and storage architecture in a distributed
production deployment.

### Month-scoped overwrite

The Iceberg write replaces only records in the requested month. This
supports repeatable backfills and corrections while preserving data for
other months.

## Limitations and Future Improvements

-   The Hadoop Catalog and local warehouse are designed for a
    single-host learning environment.
-   Spark runs on one Docker host; the project does not demonstrate a
    multi-node Spark cluster or petabyte-scale execution.
-   Iceberg dependencies may be downloaded again by short-lived Spark
    containers.
-   Checking that a raw file exists and is non-empty does not fully
    validate file integrity.
-   Schema alignment reports extra columns and fails on missing target
    columns; it does not automatically resolve arbitrary schema or type
    changes.
-   Availability of a selected month depends on the TLC publication
    schedule.
-   A clean deployment on a different host requires environment-specific
    paths, user IDs, group IDs, and permissions.
-   The repository does not include the raw datasets, processed Parquet
    files, Airflow logs, or Iceberg warehouse data; these are generated
    or downloaded at runtime.

## Acknowledgements

-   NYC Taxi & Limousine Commission for publishing the Yellow Taxi trip
    records.
-   Hamrah Academy, as the learning context for the Data Engineering
    Bootcamp 2 project.

------------------------------------------------------------------------

**Author:** [SaniaSayari](https://github.com/SaniaSayari)
