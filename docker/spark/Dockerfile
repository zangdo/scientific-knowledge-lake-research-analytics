# Custom Apache Spark 3.5.6 + Iceberg 1.9.2 + S3A image for K3s
# Pre-bakes all required JARs and installs openalex-lake on Python 3.11 via uv.
FROM apache/spark:3.5.6-python3

USER root

# Pre-bake Iceberg + Hadoop AWS JARs into /opt/spark/jars
ARG MAVEN_CENTRAL=https://repo1.maven.org/maven2
RUN curl -fsSL "${MAVEN_CENTRAL}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.9.2/iceberg-spark-runtime-3.5_2.12-1.9.2.jar" \
      -o /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.9.2.jar && \
    curl -fsSL "${MAVEN_CENTRAL}/org/apache/iceberg/iceberg-aws-bundle/1.9.2/iceberg-aws-bundle-1.9.2.jar" \
      -o /opt/spark/jars/iceberg-aws-bundle-1.9.2.jar && \
    curl -fsSL "${MAVEN_CENTRAL}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" \
      -o /opt/spark/jars/hadoop-aws-3.3.4.jar && \
    curl -fsSL "${MAVEN_CENTRAL}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" \
      -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar

# Install Python 3.11 into /opt/python via uv (world-readable so non-root `spark` user can execute it)
ENV UV_PYTHON_INSTALL_DIR="/opt/python"
RUN curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh && \
    uv python install 3.11 && \
    uv venv --python 3.11 /opt/venv && \
    chmod -R a+rX /opt/python

ENV PATH="/opt/venv/bin:${PATH}" \
    PYSPARK_PYTHON="/opt/venv/bin/python" \
    PYSPARK_DRIVER_PYTHON="/opt/venv/bin/python"

# Install openalex-lake package (includes sql/ and manifests/) + downloader deps
WORKDIR /opt/app
COPY pyproject.toml README.md ./
COPY src/ ./src/
COPY sql/ ./sql/
COPY manifests/ ./manifests/
COPY jobs/ ./jobs/

RUN uv pip install --python /opt/venv/bin/python --no-cache ".[download]" && \
    chown -R spark:spark /opt/app /opt/venv

COPY docker/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER spark
WORKDIR /opt/app
