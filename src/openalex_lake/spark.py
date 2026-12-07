"""SparkSession factory shared by the ETL, Gold and benchmark jobs.

Two modes:
* **Cluster (spark-submit on K3s):** the Spark image / spark-defaults (member A) already define the
  Iceberg catalog, S3A and executor settings. We only attach to the session (`getOrCreate`).
* **Local dev (python -m / uv run):** we build a local[*] session that pulls the Iceberg runtime via
  `spark.jars.packages` and configures catalog `lake` from environment variables:

  LAKE_CATALOG            catalog name (default: lake)
  LAKE_CATALOG_URI        Iceberg REST URI; when set -> type=rest, otherwise type=hadoop
  LAKE_WAREHOUSE          warehouse location (default: file:///data/lake/warehouse for hadoop)
  LAKE_S3_ENDPOINT        S3/MinIO endpoint for s3a:// (Bronze) and Iceberg S3FileIO
  AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY   MinIO credentials (never commit them)
  SPARK_MASTER            default local[*];  SPARK_DRIVER_MEMORY default 4g
  LAKE_SPARK_LOCAL_DIR    default /data/spark-local when it exists

The public `openalex` bucket is always read anonymously (per-bucket S3A credentials provider), so
`--bronze-root s3a://openalex/data` reads straight from OpenAlex S3 for debugging.
"""

from __future__ import annotations

import os

SPARK_VERSION = "3.5.6"
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2"
ICEBERG_AWS_PACKAGE = "org.apache.iceberg:iceberg-aws-bundle:1.9.2"
HADOOP_AWS_PACKAGES = ("org.apache.hadoop:hadoop-aws:3.3.4", "com.amazonaws:aws-java-sdk-bundle:1.12.262")


def catalog_name() -> str:
    return os.environ.get("LAKE_CATALOG", "lake")


def _launched_by_spark_submit() -> bool:
    return "PYSPARK_GATEWAY_PORT" in os.environ


def local_conf(need_s3a: bool = False) -> dict[str, str]:
    """Spark conf for a local dev session (ignored under spark-submit)."""
    cat = catalog_name()
    uri = os.environ.get("LAKE_CATALOG_URI")
    endpoint = os.environ.get("LAKE_S3_ENDPOINT")
    packages = [ICEBERG_PACKAGE]
    if need_s3a or endpoint:  # hadoop-aws + SDK bundle (~280 MB) only when s3a:// is actually read
        packages += HADOOP_AWS_PACKAGES
    conf = {
        "spark.master": os.environ.get("SPARK_MASTER", "local[*]"),
        "spark.driver.memory": os.environ.get("SPARK_DRIVER_MEMORY", "4g"),
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        f"spark.sql.catalog.{cat}": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.session.timeZone": "UTC",
        # keep enough UI history for the benchmark collector (Spark REST API)
        "spark.ui.retainedJobs": "5000",
        "spark.ui.retainedStages": "20000",
        "spark.ui.retainedTasks": "500000",
        "spark.sql.ui.retainedExecutions": "2000",
        # public OpenAlex bucket: anonymous, us-east-1
        "spark.hadoop.fs.s3a.bucket.openalex.aws.credentials.provider":
            "org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider",
        "spark.hadoop.fs.s3a.bucket.openalex.endpoint": "s3.amazonaws.com",
        "spark.hadoop.fs.s3a.bucket.openalex.endpoint.region": "us-east-1",
    }
    local_dir = os.environ.get("LAKE_SPARK_LOCAL_DIR", "/data/spark-local")
    if os.path.isdir(local_dir):
        conf["spark.local.dir"] = local_dir
    if uri:
        conf[f"spark.sql.catalog.{cat}.type"] = "rest"
        conf[f"spark.sql.catalog.{cat}.uri"] = uri
        if os.environ.get("LAKE_WAREHOUSE"):
            conf[f"spark.sql.catalog.{cat}.warehouse"] = os.environ["LAKE_WAREHOUSE"]
    else:
        conf[f"spark.sql.catalog.{cat}.type"] = "hadoop"
        conf[f"spark.sql.catalog.{cat}.warehouse"] = os.environ.get(
            "LAKE_WAREHOUSE", "file:///data/lake/warehouse")
    if endpoint:
        packages.append(ICEBERG_AWS_PACKAGE)
        conf.update({
            "spark.hadoop.fs.s3a.endpoint": endpoint,
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": str(endpoint.startswith("https")).lower(),
            f"spark.sql.catalog.{cat}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
            f"spark.sql.catalog.{cat}.s3.endpoint": endpoint,
            f"spark.sql.catalog.{cat}.s3.path-style-access": "true",
            f"spark.sql.catalog.{cat}.client.region": os.environ.get("AWS_REGION", "us-east-1"),
        })
        if os.environ.get("AWS_ACCESS_KEY_ID"):
            conf["spark.hadoop.fs.s3a.access.key"] = os.environ["AWS_ACCESS_KEY_ID"]
            conf["spark.hadoop.fs.s3a.secret.key"] = os.environ.get("AWS_SECRET_ACCESS_KEY", "")
    extra = os.environ.get("LAKE_EXTRA_PACKAGES")
    if extra:
        packages += [p for p in extra.split(",") if p]
    conf["spark.jars.packages"] = ",".join(packages)
    return conf


def get_spark(app_name: str, conf: dict[str, str] | None = None, need_s3a: bool = False):
    """Return a SparkSession with the Iceberg catalog available as `lake` (or $LAKE_CATALOG)."""
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name)
    if not _launched_by_spark_submit():
        for k, v in local_conf(need_s3a).items():
            builder = builder.config(k, v)
    for k, v in (conf or {}).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    cat = catalog_name()
    if not spark.conf.get(f"spark.sql.catalog.{cat}", None):
        raise RuntimeError(
            f"Iceberg catalog '{cat}' is not configured (spark.sql.catalog.{cat}). "
            "Set it in spark-defaults / spark-submit --conf, or run locally without spark-submit.")
    if spark.conf.get(f"spark.sql.catalog.{cat}.type", "") == "hadoop":
        _quiet_logger(spark, "org.apache.iceberg.hadoop.HadoopTableOperations")
    return spark


def _quiet_logger(spark, name: str) -> None:
    """Hadoop catalog logs a full stack trace (WARN) for every new table: version-hint.text not
    found yet. Harmless, but it buries the job output, so raise that one logger to ERROR."""
    try:
        jvm = spark.sparkContext._jvm
        jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
            name, jvm.org.apache.logging.log4j.Level.ERROR)
    except Exception:  # noqa: BLE001 - logging tweak only
        pass


def run_sql_script(spark, statements: list[str], log=print) -> None:
    for stmt in statements:
        log("  SQL> " + " ".join(stmt.split())[:120])
        spark.sql(stmt)
