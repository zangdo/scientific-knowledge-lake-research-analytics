#!/usr/bin/env bash
# Submit OpenAlex Spark jobs (silver / gold / bench) to K3s cluster mode.
# Usage:
#   ./scripts/spark-submit-k8s.sh jobs/silver.py 2 --tier micro
#   ./scripts/spark-submit-k8s.sh jobs/gold.py 2
#   ./scripts/spark-submit-k8s.sh jobs/bench.py 3 run --experiments all --tier small --repeat 3 --warmup 1 --verify

set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <job_script> [executors=2] [job_args...]"
  exit 1
fi

JOB_SCRIPT="$1"
shift

EXECUTORS="2"
if [[ $# -ge 1 && "$1" =~ ^[0-9]+$ ]]; then
  EXECUTORS="$1"
  shift
fi

MASTER_IP="${K3S_MASTER_IP:-192.168.4.108}"
IMAGE="${SPARK_IMAGE:-openalex-spark:3.5.6}"

# Run spark-submit inside a transient pod or local spark-submit pointing to K3s API.
# Using kubectl run / spark-submit from inside the cluster ensures k8s://https://kubernetes.default.svc works cleanly.
kubectl -n lake run "spark-submit-$(date +%s)" \
  --rm -i --restart=Never \
  --image="$IMAGE" \
  --image-pull-policy=IfNotPresent \
  --overrides='{"spec":{"serviceAccountName":"spark"}}' \
  --env="AWS_ACCESS_KEY_ID=minioadmin" \
  --env="AWS_SECRET_ACCESS_KEY=minioadmin123" \
  --env="AWS_REGION=us-east-1" \
  --env="LAKE_BRONZE_ROOT=s3a://bronze/openalex/2026-10-14" \
  --command -- \
  /opt/spark/bin/spark-submit \
    --master "k8s://https://kubernetes.default.svc:443" \
    --deploy-mode cluster \
    --name "openalex-$(basename "$JOB_SCRIPT" .py)" \
    --conf "spark.kubernetes.container.image=$IMAGE" \
    --conf "spark.kubernetes.container.image.pullPolicy=IfNotPresent" \
    --conf "spark.executor.instances=$EXECUTORS" \
    --conf "spark.executor.cores=2" \
    --conf "spark.executor.memory=4g" \
    --conf "spark.executor.memoryOverhead=1536m" \
    --conf "spark.kubernetes.executor.request.cores=1500m" \
    --conf "spark.kubernetes.driver.nodeSelector.kubernetes.io/hostname=k3s-node-3" \
    --conf "spark.kubernetes.driverEnv.AWS_ACCESS_KEY_ID=minioadmin" \
    --conf "spark.kubernetes.driverEnv.AWS_SECRET_ACCESS_KEY=minioadmin123" \
    --conf "spark.kubernetes.driverEnv.LAKE_BRONZE_ROOT=s3a://bronze/openalex/2026-10-14" \
    --conf "spark.executorEnv.AWS_ACCESS_KEY_ID=minioadmin" \
    --conf "spark.executorEnv.AWS_SECRET_ACCESS_KEY=minioadmin123" \
    --conf "spark.hadoop.fs.s3a.access.key=minioadmin" \
    --conf "spark.hadoop.fs.s3a.secret.key=minioadmin123" \
    --conf "spark.local.dir=/tmp/spark-scratch" \
    --conf "spark.sql.catalog.lake.s3.access-key-id=minioadmin" \
    --conf "spark.sql.catalog.lake.s3.secret-access-key=minioadmin123" \
    "local:///opt/app/$JOB_SCRIPT" "$@"
