FROM apache/airflow:3.3.2

ARG AIRFLOW_VERSION=3.3.2
ARG DOCKER_PROVIDER_VERSION=4.5.9

USER airflow

COPY requirements.txt /requirements.txt

RUN PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" && \
    python -m pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
