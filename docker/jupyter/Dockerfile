FROM quay.io/jupyter/base-notebook:python-3.12

USER root

# Java 17 + tini
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        tini \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_HOME=/opt/conda/lib/python3.12/site-packages/pyspark \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    PATH=/opt/conda/lib/python3.12/site-packages/pyspark/bin:$PATH

# Python packages
RUN pip install --no-cache-dir \
        pyspark==4.0.1 \
        delta-spark==4.0.1 \
        boto3 \
        pandas \
        numpy \
        pyarrow \
        scikit-learn \
        xgboost \
        requests \
        matplotlib \
        seaborn

# Delta Lake + S3A dependencies
COPY jars/delta-spark_2.13-4.0.1.jar \
     ${SPARK_HOME}/jars/delta-spark_2.13-4.0.1.jar

COPY jars/delta-storage-4.0.1.jar \
     ${SPARK_HOME}/jars/delta-storage-4.0.1.jar

COPY jars/hadoop-aws-3.4.1.jar \
     ${SPARK_HOME}/jars/hadoop-aws-3.4.1.jar

COPY jars/bundle-2.24.6.jar \
     ${SPARK_HOME}/jars/bundle-2.24.6.jar

COPY jars/antlr4-runtime-4.13.1.jar \
     ${SPARK_HOME}/jars/antlr4-runtime-4.13.1.jar

COPY jars/wildfly-openssl-1.1.3.Final.jar \
     ${SPARK_HOME}/jars/wildfly-openssl-1.1.3.Final.jar

USER ${NB_UID}

WORKDIR /home/jovyan/work

ENTRYPOINT ["tini", "--"]

CMD ["start-notebook.py", "--IdentityProvider.token=", "--ServerApp.allow_root=False"]