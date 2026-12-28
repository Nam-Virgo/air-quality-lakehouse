ARG AIRFLOW_VERSION=3.3.1

FROM apache/airflow:${AIRFLOW_VERSION}-python3.12

USER root

# Java 17
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        curl \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PATH=${JAVA_HOME}/bin:${PATH}

USER airflow

# Airflow Spark provider + PySpark + libraries
RUN pip install --no-cache-dir \
        "apache-airflow-providers-apache-spark==6.3.2" \
        "pyspark==4.0.1" \
        "delta-spark==4.0.1" \
        boto3 \
        requests \
        pandas \
        numpy \
        pyarrow \
        scikit-learn \
        xgboost
