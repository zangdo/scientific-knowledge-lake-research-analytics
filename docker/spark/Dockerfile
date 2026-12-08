# Custom Apache Spark 3.5.6 + Iceberg 1.9.2 + S3A image for K3s
# Pre-bakes all required JARs and installs openalex-lake so spark-submit starts offline & fast.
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

# Install openalex-lake package (includes sql/ and manifests/) + downloader deps
WORKDIR /opt/app
COPY pyproject.toml README.md ./
COPY src/ ./src/
COPY sql/ ./sql/
COPY manifests/ ./manifests/
COPY jobs/ ./jobs/

RUN pip install --no-cache-dir ".[download]" && \
    chown -R spark:spark /opt/app

COPY docker/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER spark
WORKDIR /opt/app
