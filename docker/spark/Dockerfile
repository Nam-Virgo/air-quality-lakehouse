FROM apache/spark:4.0.1-scala2.13-java17-python3-ubuntu

ARG DELTA_VERSION=4.0.1

ENV SPARK_HOME=/opt/spark \
    JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/python312/bin:/opt/spark/bin:/opt/spark/sbin:$PATH \
    PYSPARK_PYTHON=/opt/python312/bin/python3 \
    PYSPARK_DRIVER_PYTHON=/opt/python312/bin/python3 \
    PYTHONUNBUFFERED=1 \
    HOME=/tmp

USER root

# ============================================================
# Install build dependencies for Python 3.12
# ============================================================
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        wget \
        ca-certificates \
        libssl-dev \
        zlib1g-dev \
        libbz2-dev \
        libreadline-dev \
        libsqlite3-dev \
        libncursesw5-dev \
        xz-utils \
        tk-dev \
        libxml2-dev \
        libxmlsec1-dev \
        libffi-dev \
        liblzma-dev \
        uuid-dev \
    && rm -rf /var/lib/apt/lists/*

# ============================================================
# Build Python 3.12 directly inside Ubuntu 22.04
# ============================================================
RUN cd /tmp \
    && wget https://www.python.org/ftp/python/3.12.14/Python-3.12.14.tgz \
    && tar -xzf Python-3.12.14.tgz \
    && cd Python-3.12.14 \
    && ./configure \
        --prefix=/opt/python312 \
        --with-ensurepip=install \
        --enable-optimizations \
    && make -j"$(nproc)" \
    && make altinstall \
    && ln -s /opt/python312/bin/python3.12 /opt/python312/bin/python3 \
    && ln -s /opt/python312/bin/pip3.12 /opt/python312/bin/pip3 \
    && rm -rf /tmp/Python-3.12.14 /tmp/Python-3.12.14.tgz

# ============================================================
# Verify Python
# ============================================================
RUN /opt/python312/bin/python3 --version \
    && /opt/python312/bin/python3 -m pip --version

# ============================================================
# Python packages
# ============================================================
RUN /opt/python312/bin/python3 -m pip install --no-cache-dir \
        delta-spark==${DELTA_VERSION} \
        boto3 \
        pandas \
        numpy \
        pyarrow \
        scikit-learn \
        xgboost \
        requests

# ============================================================
# Delta Lake / S3A JARs
# ============================================================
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

# ============================================================
# Spark configuration
# ============================================================
COPY config/spark/spark-defaults.conf \
     ${SPARK_HOME}/conf/spark-defaults.conf

COPY config/spark/log4j2.properties \
     ${SPARK_HOME}/conf/log4j2.properties

# ============================================================
# Project directories
# ============================================================
RUN mkdir -p \
        /opt/project/src \
        /opt/project/notebooks \
        /opt/project/models \
        /opt/spark-work \
    && chmod -R 777 \
        /opt/project \
        /opt/spark-work \
        ${SPARK_HOME}/jars \
        /opt/python312

WORKDIR /opt/project

USER spark

ENTRYPOINT ["/usr/bin/tini", "--"]

CMD ["bash"]