# Scientific Knowledge Lake: Large-Scale Research Analytics

> **Big Data Storage and Processing — Capstone Project (Project 4 • Level: Advanced+)**
> School of Information and Communication Technology (SoICT) — Hanoi University of Science and Technology (HUST)

[![Kubernetes](https://img.shields.io/badge/Cluster-K3s%20(3%20Nodes)-326CE5?logo=kubernetes&logoColor=white)](https://k3s.io/)
[![Storage](https://img.shields.io/badge/Object%20Storage-Distributed%20MinIO-C72E49?logo=minio&logoColor=white)](https://min.io/)
[![Table Format](https://img.shields.io/badge/Lakehouse-Apache%20Iceberg-4E9BCD?logo=apache&logoColor=white)](https://iceberg.apache.org/)
[![Processing](https://img.shields.io/badge/Processing-Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Serving](https://img.shields.io/badge/SQL%20Serving-Trino-DD00A1?logo=trino&logoColor=white)](https://trino.io/)
[![Dashboard](https://img.shields.io/badge/BI-Apache%20Superset-20A7C9?logo=apachesuperset&logoColor=white)](https://superset.apache.org/)
[![Dataset](https://img.shields.io/badge/Dataset-OpenAlex%20(20--60%20GB)-0F172A)](https://docs.openalex.org/download-all-data/openalex-snapshot)

---

## 1. Overview & Business Question

Scholarly metadata is a classic **large-scale, semi-structured, graph-like Big Data problem**: hundreds of millions of publications with deeply nested authorship structures, many-to-many institutional affiliations, hierarchical topic taxonomies, and massive citation networks.

**Core Business Question:**
> *How can a distributed analytical platform efficiently process large-scale scholarly metadata (OpenAlex) to reveal research trends, cross-institutional/cross-country collaboration patterns, and citation structure — while quantitatively understanding distributed joins, shuffle I/O, data skew, partitioning, scalability, and fault recovery?*

This repository implements an end-to-end, reproducible **Scientific Knowledge Lake** deployed on a **3-node Kubernetes (K3s) cluster**, focusing on systems engineering rigor: physical execution plans (`EXPLAIN FORMATTED`), Spark DAG/Shuffle analysis, natural data-skew mitigation, and controlled fault-injection experiments.

---

## 2. System Architecture

```mermaid
flowchart LR
    S3["OpenAlex Public S3\n(Snapshot JSONL.gz)"] --> DL["Reproducible Downloader\n(Python / uv + Pinned Manifest)"]
    DL --> MinIO["Distributed MinIO\n(3 Nodes x 2 Drives = 6 PVs)"]
    MinIO --> Bronze["Bronze Layer\n(Immutable Raw JSONL.gz)"]
    Bronze --> Spark["Apache Spark on K3s\n(Multi-Node Executors)"]
    Spark <--> Catalog["Iceberg REST Catalog\n(PostgreSQL Backend)"]
    Spark --> Lake["Silver & Gold Layers\n(Apache Iceberg / Parquet)"]
    Lake --> MinIO
    Lake --> Trino["Distributed Trino\n(1 Coordinator + 2 Workers)"]
    Trino --> Superset["Apache Superset\n(Interactive Dashboard)"]
    Spark -.-> SHS["Spark History Server\n(DAG, Shuffle & Task Skew UI)"]
```

### Key Architectural Justifications
| Layer | Technology | Why This Choice? |
| :--- | :--- | :--- |
| **Orchestration** | **K3s (3 physical nodes)** | Lightweight, production-grade Kubernetes supporting true multi-node scheduling, pod-level fault injection (`kubectl delete pod`), and zero single-machine Docker Compose limitations. |
| **Object Storage** | **Distributed MinIO** | S3-compatible distributed erasure-coded storage across all 3 nodes (6 local PVs), tolerating node failure while providing high-throughput LAN I/O. |
| **Table Format & Catalog** | **Apache Iceberg + REST Catalog (PostgreSQL)** | ACID snapshots, hidden partitioning, partition/file pruning, and native Spark + Trino interoperability without the operational overhead of Hive Metastore. |
| **Distributed Processing** | **Apache Spark on Kubernetes** | Industry-standard engine for large multi-table joins, Catalyst query plans, Adaptive Query Execution (AQE), and deep shuffle/skew observability via Spark History Server. |
| **Interactive Serving & BI** | **Trino + Apache Superset** | Distributed MPP SQL engine querying Iceberg tables directly with low latency, feeding interactive research-analytics dashboards. |

---

## 3. Data Model & OpenAlex Subset Strategy

### Reproducible Subset-Selection Strategy
Rather than downloading the entire >400 GB OpenAlex snapshot or taking an arbitrary sample that breaks foreign keys, we use a **deterministic manifest-driven strategy**:
1. **100% Full Dimension Tables (< 300 MB compressed):** Ingest all `Institutions`, `Topics`, and `Sources` to guarantee referential integrity across joins and provide realistic Large × Small broadcast-join candidates.
2. **Pinned Manifest Subsets for `Works` & `Authors`:** Freeze deterministic S3 partition lists in Git (`manifest_micro`, `manifest_small`, `manifest_medium`, `manifest_large`) to support exact reproducibility and progressive scaling from **Micro (~200 MB)** up to **Large (20–60 GB processed lakehouse)**.

### Lakehouse Schema (Curated Silver Layer)

```mermaid
erDiagram
    WORKS ||--o{ WORK_AUTHORSHIPS : "has"
    AUTHORS ||--o{ WORK_AUTHORSHIPS : "writes"
    INSTITUTIONS ||--o{ WORK_AUTHORSHIPS : "affiliates"
    WORKS ||--o{ WORK_TOPICS : "tagged_with"
    TOPICS ||--o{ WORK_TOPICS : "categorizes"
    WORKS ||--o{ WORK_CITATIONS : "cites"
    WORKS ||--o{ WORK_CITATIONS : "cited_by"
    SOURCES ||--o{ WORKS : "publishes"

    WORKS {
        string work_id PK
        int publication_year
        string type
        int cited_by_count
        boolean is_oa
        string oa_status
        string primary_topic_id FK
        string primary_domain_id
        string source_id FK
    }
    AUTHORS {
        string author_id PK
        string display_name
        int works_count
        int cited_by_count
        string last_known_inst_id FK
    }
    INSTITUTIONS {
        string institution_id PK
        string display_name
        string country_code
        string type
    }
    TOPICS {
        string topic_id PK
        string display_name
        string subfield_name
        string field_name
        string domain_name
    }
    SOURCES {
        string source_id PK
        string display_name
        string type
        boolean is_oa
    }
    WORK_AUTHORSHIPS {
        string work_id FK
        string author_id FK
        string institution_id FK
        string country_code
        string author_position
    }
    WORK_TOPICS {
        string work_id FK
        string topic_id FK
        double score
        boolean is_primary
    }
    WORK_CITATIONS {
        string citing_work_id FK
        string cited_work_id FK
        int citing_year
    }
```

---

## 4. Analytical Workloads & System Experiments

### Mandatory Research Analytics
1. **Publications & Citation Distributions:** Output trends by year/topic and long-tail citation quantiles (p50, p90, p99).
2. **Institutional & Cross-Country Collaboration:** Top research institutions/countries and international co-authorship matrices.
3. **Emerging-Topic Indicators:** Transparent multi-year topic growth acceleration metrics (CAGR + minimum-volume threshold).
4. **Open-Access & Venue Trends:** Evolution of OA models (`gold`, `green`, `hybrid`, `bronze`, `closed`) and top publishing sources.
5. **Multi-Table Distributed Joins & Graph-Like Analysis:**
   - 5-way distributed join (`works ⋈ work_authorships ⋈ authors ⋈ institutions ⋈ topics`).
   - **Institutional Collaboration Network** (self-join on `work_authorships` to extract co-authorship edges & degree centrality).
   - **Cross-Domain Citation Flow** (`work_citations ⋈ works` self-join).

### Quantitative Systems Experiments (Small → Large)
| ID | Experiment | Comparison / Method | Key Metrics Collected |
| :-: | :--- | :--- | :--- |
| **E1** | **Join Strategy** | `SortMergeJoin` vs `BroadcastHashJoin` (Large × Small) & `Repartitioned/Bucketed Join` (Large × Large) | Runtime, Shuffle Read/Write, Peak Memory, Spill, `EXPLAIN FORMATTED` |
| **E2** | **Data Scale & Scale-Out** | Progressive dataset scale (**Small → Medium → Large**) + cluster scale-out (**1 → 2 → 3 nodes**) | Runtime, Throughput (rows/s), Speedup ($T_1/T_n$), Efficiency |
| **E3** | **Data Skew & Mitigation** | Natural skew (e.g., mega-collaboration papers like CERN) — Baseline vs **Spark AQE Skew Join** vs **Manual Key Salting** | Task duration distribution (`min / p50 / p95 / max`), straggler elimination |
| **E4** | **Partitioning Layout** | Unpartitioned vs `publication_year` vs `(publication_year, primary_domain_id)` / Iceberg bucketing | Partition/file pruning, bytes scanned, small-file count, join latency |
| **E5** | **Fault Tolerance** | Force-kill Spark Executor pod (`kubectl delete pod --force`) mid-shuffle join at Large scale | `FetchFailedException` recovery, stage recomputation overhead, checksum consistency |

---

## 5. Repository Structure

```text
.
├── README.md                    # Project overview, architecture & experiment matrix
├── NODE_SETUP_AND_SYNC.md       # Single Source of Truth for 3-node Windows -> K3s sync
├── sync.md                      # Operational sync log: per-node access info, work log, known issues
├── scripts/
│   ├── create-vm.ps1            # Automated VirtualBox Ubuntu 24.04 VM provisioning (Windows)
│   └── setup-node.sh            # Universal Linux node preparation script (node-agnostic)
├── pyproject.toml / uv.lock     # uv project (Python tooling: manifests, ETL, analytics, benchmarks)
├── src/openalex_lake/
│   ├── manifest.py              # Deterministic subset manifests (openalex-manifest)
│   ├── etl/                     # Bronze -> Silver (openalex-silver) + data quality, Silver -> Gold (openalex-gold)
│   └── bench/                   # Benchmark harness E1-E4 (openalex-bench) + Spark REST metrics collector
├── jobs/                        # spark-submit entry points (silver.py, gold.py, bench.py)
├── manifests/                   # Frozen subset manifests (micro/small/medium/large + dimensions) for snapshot 2026-10-14
├── sql/
│   ├── ddl/                     # Iceberg DDL: silver.sql (curated layer + dq_report), experiments.sql (E1/E4 layouts)
│   ├── gold/                    # Spark SQL Gold tables for the 5 analytics groups
│   └── analytics/trino/         # Interactive Trino queries (Superset datasets)
├── tests/                       # pytest: pure-Python units + Spark end-to-end (-m spark)
├── k8s/                         # (Upcoming) K3s manifests for MinIO, Iceberg REST, Spark, Trino, Superset
├── benchmarks/                  # Experiment results (CSV/JSONL + plans); results-dev/ = local dry runs
└── docs/                        # 7-day plan, DATA_MODEL.md, ETL_ANALYTICS_BENCHMARKS.md; (Upcoming) report
```

---

## 6. Quickstart & Multi-Node Setup

All 3 cluster nodes are standardized using identical Windows → VirtualBox (Ubuntu 24.04 LTS Server, Bridged LAN) environments before electing the K3s Master.

👉 **Follow the step-by-step node setup and team synchronization guide:** **[NODE_SETUP_AND_SYNC.md](./NODE_SETUP_AND_SYNC.md)**

---

## 7. Team & Infrastructure

- **Team Size:** 2 members
- **Cluster:** 3 physical Windows hosts running bridged Ubuntu 24.04 LTS K3s nodes over LAN
- **Course:** Big Data Storage and Processing — HUST SoICT
