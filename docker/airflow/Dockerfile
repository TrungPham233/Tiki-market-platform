# Airflow image for this project.
#
# The stock apache/airflow image has neither Java nor PySpark, and Airflow 2.8 pins
# SQLAlchemy < 2 while the project code needs SQLAlchemy 2. So the project gets its own
# virtualenv (/opt/project-venv) built from the same requirements.txt as local runs and CI.
# DAG tasks call that interpreter; Airflow itself keeps its own packages untouched.
#
# Build context is the repository root:  docker compose build airflow
FROM apache/airflow:2.8.3-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java17 \
    && mkdir -p /opt/project-venv \
    && chown airflow:root /opt/project-venv
ENV JAVA_HOME=/opt/java17

USER airflow
COPY requirements.txt /tmp/project-requirements.txt
# The base image sets PIP_USER=true, which pip refuses inside a virtualenv.
RUN export PIP_USER=false \
    && python -m venv /opt/project-venv \
    && /opt/project-venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/project-venv/bin/pip install --no-cache-dir -r /tmp/project-requirements.txt

# Download the Delta Lake and Spark-Kafka jars once at build time, so tasks do not need
# Maven at run time. The Kafka connector version follows the installed Spark version.
RUN /opt/project-venv/bin/python -c "\
import pyspark; \
from pyspark.sql import SparkSession; \
from delta import configure_spark_with_delta_pip; \
kafka = 'org.apache.spark:spark-sql-kafka-0-10_2.12:' + pyspark.__version__; \
configure_spark_with_delta_pip(SparkSession.builder.master('local[1]'), extra_packages=[kafka]).getOrCreate().stop()"

ENV PROJECT_PYTHON=/opt/project-venv/bin/python \
    PROJECT_DIR=/opt/airflow \
    PYTHONPATH=/opt/airflow
