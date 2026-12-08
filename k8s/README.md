# Kubernetes (K3s) Deployment Guide — OpenAlex Scientific Knowledge Lake

## 1. Build & Load Custom Spark Image (`openalex-spark:3.5.6`)

Run on **each K3s node** (or build on 1 node, `docker save`, and `k3s ctr images import` on all 3 nodes):

```bash
docker build -t openalex-spark:3.5.6 -f docker/spark/Dockerfile .
docker save openalex-spark:3.5.6 | sudo k3s ctr images import -
```

*(Note: `k3s` uses its own `containerd` runtime, so importing via `k3s ctr images import` is required for `imagePullPolicy: IfNotPresent`.)*

---

## 2. Deploy Core Services

### Mode A: Single-node test on `k3s-node-3` (before 3-node LAN join)
```bash
kubectl apply -f k8s/00-namespace-rbac.yaml
kubectl apply -f k8s/10-minio-1node.yaml
kubectl apply -f k8s/15-minio-init-buckets.yaml
kubectl apply -f k8s/20-catalog.yaml
kubectl apply -f k8s/30-spark-history.yaml
kubectl apply -f k8s/40-trino.yaml
kubectl apply -f k8s/50-superset.yaml
```

### Mode B: Full 3-node Distributed Cluster (after `k3s-node-1` & `k3s-node-2` join)
```bash
kubectl apply -f k8s/00-namespace-rbac.yaml
kubectl apply -f k8s/10-minio-3node.yaml
kubectl apply -f k8s/15-minio-init-buckets.yaml
kubectl apply -f k8s/20-catalog.yaml
kubectl apply -f k8s/30-spark-history.yaml
kubectl apply -f k8s/40-trino.yaml
kubectl -n lake scale deployment/trino-worker --replicas=2
kubectl apply -f k8s/50-superset.yaml
```

### Exposed NodePorts (on any node IP)
| Service | Port | Purpose |
| :--- | :---: | :--- |
| MinIO S3 API | `30900` | S3 endpoint for Downloader / external tools |
| MinIO Console | `30901` | Web UI (`minioadmin` / `minioadmin123`) |
| Iceberg REST | `30818` | REST Catalog `lake` |
| Trino UI & SQL | `30880` | Interactive SQL & Superset backend |
| Superset BI | `30888` | Dashboard (`admin` / `admin`) |
| Spark History | `31808` | DAG, Stages, Shuffle & Skew metrics |

---

## 3. Download Bronze Data into MinIO

```bash
export LAKE_S3_ENDPOINT="http://192.168.4.108:30900"
export AWS_ACCESS_KEY_ID="minioadmin"
export AWS_SECRET_ACCESS_KEY="minioadmin123"

# Micro tier (~210 MB works + ~570 MB dims + projected authors)
uv run --extra download openalex-download --tier micro --workers 8

# Small / Medium / Large
uv run --extra download openalex-download --tier small --workers 8
```

---

## 4. Run Spark ETL, Gold & Benchmarks on K3s

```bash
chmod +x scripts/spark-submit-k8s.sh
./scripts/spark-submit-k8s.sh jobs/silver.py 2 --tier micro
./scripts/spark-submit-k8s.sh jobs/gold.py 2
./scripts/spark-submit-k8s.sh jobs/bench.py 2 prepare --tier micro
./scripts/spark-submit-k8s.sh jobs/bench.py 2 run --experiments all --tier micro --repeat 3 --warmup 1 --verify
```
