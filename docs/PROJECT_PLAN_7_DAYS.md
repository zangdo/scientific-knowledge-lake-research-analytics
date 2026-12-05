# Phân Tích & Kế Hoạch 7 Ngày — Project 4: Scientific Knowledge Lake (OpenAlex)

> [!IMPORTANT]
> **Bối cảnh thực tế:** Đề bài gốc thiết kế cho **3 sinh viên / 12 tuần** ở mức khó nhất (**Advanced+**). Để hoàn thành trọn vẹn trong **1 tuần (7 ngày)** với **2 thành viên** trên **3 máy vật lý**, chiến lược sống còn là **ưu tiên tuyệt đối theo trọng số điểm (80% nằm ở kiến trúc dữ liệu, distributed joins, query plan và thực nghiệm)**, dùng hạ tầng nhẹ nhưng chuẩn phân tán (**K3s**), và triển khai cuốn chiếu **từ quy mô nhỏ → lớn**.

---

## 1. Phân Tích Đề Bài & Bản Đồ Trọng Số Điểm

### 1.1. Bản chất kỹ thuật của Project 4
Khác với các đề tài khác (thiên về streaming hay time-series), Project 4 tập trung vào **4 bài toán lõi của hệ thống Big Data phân tán**:
1. **Mô hình hóa dữ liệu lồng nhau (Nested → Relational/Lakehouse):** Dữ liệu OpenAlex ở dạng JSONL lồng nhiều cấp (`works` chứa mảng `authorships`, trong đó có `institutions`, `countries`, `topics`, và mảng `referenced_works` cho đồ thị trích dẫn).
2. **Large-Scale Multi-Table Joins & Shuffle:** Thực hiện các phép nối đa bảng lớn (Large × Small và Large × Large) trên Spark, đọc hiểu `EXPLAIN` / DAG và đo lường Shuffle Read/Write, Spill, Memory.
3. **Data Skew thực tế:** OpenAlex có độ lệch dữ liệu tự nhiên cực mạnh (ví dụ: bài báo vật lý năng lượng cao như CERN/ATLAS có hàng nghìn đồng tác giả và hàng trăm viện nghiên cứu trong **1 `work_id` duy nhất**, gây bùng nổ cặp khi self-join; hoặc các quốc gia US/CN, viện lớn như CAS/Harvard chiếm tỷ trọng vượt trội).
4. **Tính khả năng mở rộng & chịu lỗi (Scalability & Fault Tolerance):** Triển khai bắt buộc trên **Kubernetes** (Docker Compose trên 1 máy **không đạt yêu cầu**), chứng minh hành vi hệ thống khi tăng dữ liệu, tăng worker và khi 1 executor bị kill giữa chừng.

### 1.2. Phân bổ thời gian theo trọng số chấm điểm

| Tiêu chí đánh giá | Trọng số | Mức ưu tiên trong 7 ngày | Deliverables cốt lõi để ăn trọn điểm |
| :--- | :---: | :---: | :--- |
| **Large-scale joins** | **20%** | Cực cao | Join đa bảng (4–5 bảng) + self-join đồ thị hợp tác / citation join trên tập 20–40 GB |
| **Data/model design** | **15%** | Cực cao | ER Diagram, chiến lược chọn subset có thể tái lập, schema Bronze → Silver → Gold |
| **Analytical quality** | **15%** | Cao | Đủ 5 nhóm truy vấn bắt buộc (xu hướng, hợp tác xuyên quốc gia, emerging topics, OA, graph) |
| **Execution-plan / performance** | **15%** | Cực cao | `EXPLAIN FORMATTED`, ảnh chụp Spark UI DAG/Stages, phân tích định lượng Shuffle & Skew |
| **Scalability, skew & fault tolerance** | **15%** | Cực cao | Đủ 5 thí nghiệm: Join strategy, Data scale + Scale-out, Skew mitigation, Partitioning, Kill pod |
| **Distributed storage** | **10%** | Cao | MinIO phân tán trên 3 máy + Apache Iceberg (hidden partitioning, metadata, compaction) |
| **Dashboard** | **5%** | Trung bình (giữ gọn) | Superset nối Trino, 6–8 biểu đồ sạch đẹp phục vụ demo (tối đa 0.5 ngày) |
| **Report, reproducibility & slides** | **5%** | Cao (khóa sổ) | Git repo có script tái lập 1-lệnh, bảng log thực nghiệm, báo cáo + slide 15–20 phút |

> [!TIP]
> **Nguyên tắc sống còn:** Đừng tốn thời gian làm ML/AI hay trang trí Dashboard quá cầu kỳ (chỉ 5%). Cũng **không** cài đặt Hive Metastore hay Airflow cồng kềnh — thay bằng **Iceberg REST Catalog (nhẹ, 1 container + Postgres)** và **Python ingestion CLI (quản lý bằng `uv`)** chạy dạng Kubernetes Job/CronJob, vừa nhanh vừa dễ giải trình kỹ thuật.

---

## 2. Kiến Trúc Hệ Thống Phân Tán Trên 3 Máy

### 2.1. Luồng dữ liệu End-to-End

```mermaid
flowchart LR
    S3["OpenAlex Public S3\n(JSONL.gz Snapshot)"] --> DL["Python Downloader\n(uv + Manifest Reproducible)"]
    DL --> MinIO["Distributed MinIO\n(3 Nodes x 2 Drives = 6 PVs)"]
    MinIO --> Raw["Bronze Layer\n(Raw Immutable JSONL.gz)"]
    Raw --> Spark["Apache Spark on K3s\n(Driver + Multi-Node Executors)"]
    Spark <--> Catalog["Iceberg REST Catalog\n(PostgreSQL Backend)"]
    Spark --> Iceberg["Silver & Gold Layers\n(Apache Iceberg / Parquet)"]
    Iceberg --> MinIO
    Iceberg --> Trino["Distributed Trino\n(1 Coord + 2 Workers)"]
    Trino --> Superset["Apache Superset\n(Analytics Dashboard)"]
    Spark -.-> SHS["Spark History Server\n(DAG, Shuffle, Task Metrics)"]
```

### 2.2. Phân bổ tài nguyên trên 3 máy (K3s Cluster)

> [!WARNING]
> **Yêu cầu phần cứng & mạng giữa 3 máy:**
> - **Mạng:** Bắt buộc nối **LAN dây (Gigabit Ethernet)** qua switch/router. Không chạy shuffle 20–40 GB qua Wi-Fi vì mạng sẽ nghẽn trước khi thấy hiệu năng CPU/Spark.
> - **Hệ điều hành:** Nên chạy Linux (Ubuntu 22.04/24.04) trực tiếp hoặc VM Linux chế độ **Bridged Network** có IP tĩnh LAN (ví dụ `192.168.1.101`, `.102`, `.103`).
> - **Ổ cứng trống tối thiểu:** Mỗi máy tối thiểu **80–120 GB SSD trống** (để chứa raw subset + Iceberg Parquet + dữ liệu phân vùng thí nghiệm + Spark shuffle scratch dir).

| Thành phần | Node 1 (Master + Worker) | Node 2 (Worker) | Node 3 (Worker) | Ghi chú kỹ thuật |
| :--- | :---: | :---: | :---: | :--- |
| **Kubernetes** | K3s Server (Control Plane) | K3s Agent | K3s Agent | Cài xong trong ~15 phút |
| **Object Storage** | MinIO Pod 0 (2 local PVs) | MinIO Pod 1 (2 local PVs) | MinIO Pod 2 (2 local PVs) | Distributed Erasure Coding (6 drives), chịu chết 1 node |
| **Metadata / Catalog** | PostgreSQL + Iceberg REST | — | — | Nhẹ hơn Hive Metastore 10 lần, Spark & Trino hỗ trợ native |
| **Spark Processing** | Driver + History Server + Executor | Spark Executor(s) | Spark Executor(s) | Chạy qua `spark-submit --master k8s://` hoặc Spark Operator |
| **SQL Serving** | Trino Coordinator | Trino Worker 1 | Trino Worker 2 | Đọc trực tiếp bảng Iceberg trên MinIO |
| **BI Dashboard** | Apache Superset | — | — | Kết nối Trino qua SQLAlchemy |

---

## 3. Chiến Lược Chọn Subset & Mô Hình Dữ Liệu OpenAlex

### 3.1. Chiến lược chọn Subset tái lập (Reproducible Subset-Selection Strategy)
Toàn bộ OpenAlex Snapshot nặng hơn 400 GB nén (hơn 250 triệu bài báo). Để đạt chuẩn **20–60 GB** mà vẫn giữ **tính toàn vẹn tham chiếu (referential integrity)** cho các phép join:

1. **Tải 100% các bảng Dimension nhỏ (< 300 MB nén):**
   - `institutions` (~110k bản ghi)
   - `topics` (~4.5k bản ghi)
   - `sources` (~250k bản ghi)
   - *Lợi ích:* Đảm bảo gần như 100% khóa ngoại từ `works` sang `institutions`, `topics`, `sources` đều khớp, không bị join rỗng.
2. **Tải theo Manifest cố định (Deterministic Manifest) cho `works` và `authors`:**
   - Lấy file `manifest` chính thức từ `s3://openalex/data/works/manifest` và `s3://openalex/data/authors/manifest` (không cần tài khoản AWS, dùng `--no-sign-request`).
   - Đóng băng danh sách các phân vùng `updated_date=.../part_xxx.gz` theo thứ tự xác định (ưu tiên các phân vùng mới nhất / lọc dải `publication_year` từ 2015–2025) và lưu thành 4 file manifest trong Git: `manifest_micro.json`, `manifest_small.json`, `manifest_medium.json`, `manifest_large.json`.
   - Với `authors`: tải tập phân vùng tương ứng hoặc lấy tập `authors` có tỷ lệ giao lớn với `works` đã chọn (để phép join `work_authorships ⋈ authors` sinh dữ liệu thực tế lớn).

### 3.2. Mô hình dữ liệu (ER Diagram — Curated Silver & Gold Layer)
Đáp ứng yêu cầu "ít nhất 3 entity types" bằng cách nạp **4–5 entity types** (`Works`, `Authors`, `Institutions`, `Topics`, `Sources`) và tách cấu trúc mảng lồng nhau thành các bảng cầu (bridge tables):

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

## 4. Chiến Lược Thử Nghiệm Tăng Dần Quy Mô (Small → Large)

Để tránh bẫy "tải 40 GB về rồi code lỗi hết thời gian debug", toàn bộ pipeline và thí nghiệm được chia làm **4 nấc quy mô cố định** (mỗi nấc lớn bao hàm nấc nhỏ):

| Nấc quy mô | Dung lượng Raw (.gz) | Dung lượng Uncompressed JSON (ước tính) | Dung lượng Curated Iceberg + Bridge | Số bản ghi `works` (ước tính) | Mục đích & Thời điểm chạy |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **Tier 0: Micro** | ~150–250 MB | ~1.0–1.5 GB | ~300–500 MB | ~100K – 200K | **Ngày 2–3:** Smoke test toàn bộ pipeline từ S3 → MinIO → Spark → Iceberg → Trino → Superset trong < 2 phút. |
| **Tier 1: Small** | ~1.5–2 GB | ~10–14 GB | ~2.5–3.5 GB | ~1M – 1.5M | **Ngày 4:** Kiểm thử chạy phân tán thực tế trên 3 node K3s, chạy thử script benchmark và debug Spark UI. |
| **Tier 2: Medium** | ~6–8 GB | ~40–55 GB | ~10–14 GB | ~4M – 5M | **Ngày 5 (sáng):** Điểm bắt đầu thấy rõ áp lực Shuffle & Skew; dùng để tinh chỉnh cấu hình memory/partitions. |
| **Tier 3: Large (Mục tiêu nộp)** | **~15–20 GB (.gz)** | **~100–140 GB JSON** | **~25–35 GB Iceberg** | **~10M – 14M** | **Ngày 5 (tối) – Ngày 6:** Đạt chuẩn **20–60 GB** (tổng dữ liệu lưu trữ & xử lý ~40–55 GB) cho toàn bộ báo cáo chính thức. |

> [!NOTE]
> Lưu ý quy đổi dung lượng OpenAlex: 1 GB file `works/*.gz` nén bằng gzip tương đương khoảng **6–7 GB JSON text** khi Spark đọc giải nén, và sau khi lọc trường + nổ bảng `work_authorships` + `work_citations` lưu sang Iceberg Parquet (Snappy/Zstd) sẽ chiếm khoảng **1.5–2 GB** tùy số cột giữ lại. Khi báo cáo, ghi rõ cả 3 con số: **Raw compressed (.gz)**, **Logical/Uncompressed JSON**, và **Curated Iceberg Parquet**.

---

## 5. Ma Trận 5 Nhóm Phân Tích & 5 Thí Nghiệm Bắt Buộc

### 5.1. 5 Nhóm phân tích bắt buộc (Mandatory Analytics)
1. **Publications & Citations:** Số bài báo theo năm × lĩnh vực (`domain`/`field`/`topic`), phân phối lượt trích dẫn (p50, p90, p99, long-tail).
2. **Institution / Country & Cross-Country Collaboration:** Top viện/quốc gia theo sản lượng & trích dẫn; ma trận hợp tác xuyên quốc gia (cặp quốc gia cùng xuất hiện trên 1 bài báo).
3. **Topic Growth & Emerging Topics:** Chỉ số tăng trưởng chủ đề mới nổi minh bạch — ví dụ: tỷ lệ tăng trưởng CAGR 3 năm gần nhất kết hợp ngưỡng tối thiểu số bài để loại nhiễu.
4. **Open-Access & Source Trends:** Tỷ lệ Open Access (`gold`, `green`, `hybrid`, `bronze`, `closed`) theo năm và theo lĩnh vực; top tạp chí/hội nghị (`sources`).
5. **Multi-Table Join & Graph-Like Analysis:**
   - *Multi-table distributed join (4–5 bảng):* `works ⋈ work_authorships ⋈ authors ⋈ institutions ⋈ topics` tính hồ sơ ảnh hưởng theo tác giả – viện – chủ đề.
   - *Graph-like analysis:*
     - **Mạng hợp tác liên viện (Institutional Collaboration Graph):** Self-join `work_institutions a ⋈ work_institutions b ON a.work_id = b.work_id AND a.institution_id < b.institution_id` → tìm cặp viện hợp tác mạnh nhất & bậc (degree) của từng viện.
     - **Mạng trích dẫn xuyên lĩnh vực (Citation Flow Graph):** `work_citations c ⋈ works w1 ⋈ works w2` → lĩnh vực nào trích dẫn lĩnh vực nào nhiều nhất.

### 5.2. 5 Thí nghiệm hệ thống (System Experiments)

| # | Thí nghiệm | Kịch bản so sánh cụ thể | Chỉ số bắt buộc thu thập |
| :-: | :--- | :--- | :--- |
| **E1** | **Join Strategy** | **(a) Large × Small:** `work_authorships ⋈ institutions` ép `SortMergeJoin` (`autoBroadcastJoinThreshold=-1`) vs `BroadcastHashJoin`.<br>**(b) Large × Large:** `work_citations ⋈ works` so sánh `SortMergeJoin` thường vs `Repartitioned / Bucketed (SPJ)`. | Runtime, Shuffle Read/Write (GB), Peak Execution Memory, Spill, `EXPLAIN FORMATTED` |
| **E2** | **Data Scale & Scale-out** | **(a) Data Scale:** Chạy cùng 1 workload join+agg trên **Tier 1 (Small) → Tier 2 (Medium) → Tier 3 (Large)**.<br>**(b) Scale-out:** Cố định **Tier 3 (Large)**, chạy với **1 → 2 → 3 worker nodes** (hoặc 1 → 2 → 4 executors). | Runtime, Throughput (rows/s), Speedup ($T_1/T_n$), Efficiency, CPU/RAM/Network |
| **E3** | **Data Skew & Mitigation** | Dùng truy vấn **Institutional Collaboration Self-Join** hoặc **Author/Country Join** (có mega-papers như CERN 500+ viện).<br>So sánh: **(1) Baseline** (tắt AQE) vs **(2) Spark AQE Skew Join** vs **(3) Manual Key Salting** (hoặc tách mega-key). | Phân phối Task Duration (`min / median / p95 / max`), số straggler tasks, tổng runtime, ảnh chụp Spark UI Task Timeline |
| **E4** | **Partitioning Layout** | Tạo 2–3 bảng Iceberg cho `works` / `work_authorships`:<br>- **Layout A:** Không phân vùng (Unpartitioned)<br>- **Layout B:** Partition theo `publication_year`<br>- **Layout C:** Partition theo `(publication_year, primary_domain_id)` hoặc `bucket(32, work_id)` | Số file & GB quét được (pruning), số small files sinh ra, thời gian ghi ETL, latency truy vấn có filter & join |
| **E5** | **Fault Tolerance** | Đang chạy join nặng ở **Tier 3 (Large)** (giai đoạn Shuffle/Reduce đạt ~40–50%), chạy lệnh:<br>`kubectl delete pod <executor-pod> --grace-period=0 --force` | Thời điểm phát hiện lỗi, `FetchFailedException` & stage retry, thời gian K8s cấp lại executor, tổng thời gian chênh lệch vs chạy thường, **kiểm chứng nhất quán dữ liệu** (row count + checksum khớp 100%) |

---

## 6. Kế Hoạch Thực Thi Chi Tiết Trong 7 Ngày (Nhóm 2 Thành Viên)

### Phân vai song song không chặn nhau (Zero-Blocking Split)
- **Thành viên A (Infra, Storage, Ingestion & Serving):** K3s 3 node, MinIO phân tán, Iceberg REST Catalog, Spark-on-K8s + History Server, Downloader OpenAlex (Python/`uv`), Trino, Superset, thí nghiệm Fault Tolerance & thu thập metrics hệ thống.
- **Thành viên B (Data Model, Spark ETL, Analytics & Benchmarks):** Chiến lược subset + Manifest, ER Diagram & schema Iceberg, code PySpark ETL (Bronze → Silver → Gold), 5 nhóm truy vấn phân tích, khung chạy benchmark tự động (E1–E4), phân tích `EXPLAIN`/DAG & vẽ biểu đồ báo cáo.

### Lộ trình từng ngày

```mermaid
flowchart TD
    D1["Ngày 1: Dựng K3s 3 máy + Chốt Schema & Manifest"] --> D2["Ngày 2: MinIO + Iceberg + Spark-on-K8s + Chạy Tier 0 (Micro)"]
    D2 --> D3["Ngày 3: Hoàn thiện ETL Silver/Gold + Trino + Analytics trên Tier 0"]
    D3 --> D4["Ngày 4: Nạp Tier 1 (Small) + Benchmark Harness + Chạy thử E1–E4"]
    D4 --> D5["Ngày 5: Nạp Tier 2 (Medium) -> Tier 3 (Large) + Chạy E1, E2, E4"]
    D5 --> D6["Ngày 6: Chạy E3 (Skew) + E5 (Fault Tolerance) + Superset Dashboard"]
    D6 --> D7["Ngày 7: Phân tích DAG/Metrics + Viết Báo cáo + Rehearse Demo"]
```

| Ngày | Mục tiêu cuối ngày (Definition of Done) | Thành viên A (Platform / Infra) | Thành viên B (Data / Spark / Bench) |
| :--- | :--- | :--- | :--- |
| **Ngày 1** | Cluster K3s 3 máy xanh mượt; có sẵn 4 file Manifest và repo chuẩn. | • Cấu hình mạng LAN tĩnh & SSH 3 máy.<br>• Cài **K3s** (1 server + 2 agents), kiểm tra `kubectl get nodes`.<br>• Tạo local storage directories trên 3 node cho MinIO & Spark.<br>• Triển khai **Distributed MinIO** (3 pods × 2 drives) + kiểm tra truy cập S3 API. | • Khảo sát cấu trúc JSON thực tế của OpenAlex S3 (tải thử 1 file mỗi entity).<br>• Chốt **Subset-Selection Strategy** & sinh 4 file manifest cố định (`micro`, `small`, `medium`, `large`).<br>• Thiết kế **ER Diagram** & định nghĩa DDL cho toàn bộ bảng Iceberg.<br>• Dựng khung Git repo (`uv` project, cấu trúc thư mục rõ ràng). |
| **Ngày 2** | Chạy được Spark-on-K8s đọc/ghi bảng Iceberg trên MinIO ở **Tier 0 (Micro)**. | • Triển khai **PostgreSQL + Iceberg REST Catalog** trên K3s.<br>• Build/chọn Docker image Spark có sẵn Iceberg + Hadoop AWS S3A jars, push lên local registry (hoặc load 3 máy).<br>• Dựng **Spark History Server** đọc event logs từ MinIO.<br>• Viết **OpenAlex Downloader** (Python + `uv`) tải thẳng từ AWS S3 → MinIO theo manifest; chạy tải **Tier 0 (~200 MB)** + toàn bộ bảng dimension (`institutions`, `topics`, `sources`). | • Viết job PySpark **Bronze → Silver ETL** cho `works`, `authors`, `institutions`, `topics`, `sources` và tách bảng cầu `work_authorships`, `work_topics`, `work_citations`.<br>• Viết bước kiểm tra chất lượng dữ liệu (null keys, năm bất hợp lý, đếm bản ghi).<br>• Chạy thử ETL trên **Tier 0** và kiểm tra dữ liệu bảng Iceberg. |
| **Ngày 3** | Pipeline End-to-End chạy thông suốt trên **Tier 0 (Micro)** từ S3 đến Trino. | • Triển khai **Trino** phân tán trên K3s (1 Coordinator + 2 Workers) kết nối Iceberg REST Catalog + MinIO.<br>• Cấu hình tài nguyên (requests/limits) trên K3s để Spark & Trino không tranh chấp OOM.<br>• Bắt đầu chạy ngầm tải dữ liệu **Tier 1 (~2 GB)** và **Tier 2 (~7 GB)** vào MinIO. | • Viết đầy đủ **5 nhóm truy vấn phân tích bắt buộc** (cả Spark SQL cho Gold tables & Trino SQL cho truy vấn tương tác).<br>• Kiểm chứng logic **Graph-like analysis** (self-join hợp tác liên viện + citation flow).<br>• Xuất thử `EXPLAIN FORMATTED` và kiểm tra Spark History Server đã ghi nhận đủ DAG & Shuffle metrics chưa. |
| **Ngày 4** | Chạy ổn định ở **Tier 1 (Small)**; hoàn thiện công cụ benchmark tự động. | • Giám sát và hoàn tất tải **Tier 2 (Medium)**; bắt đầu tải ngầm **Tier 3 (Large ~15–20 GB .gz)** qua đêm.<br>• Thiết lập script thu thập CPU/RAM/Network trên 3 node trong lúc chạy thí nghiệm.<br>• Triển khai **Apache Superset** trên K3s và kết nối sẵn với Trino. | • Chạy full ETL + 5 truy vấn phân tích trên **Tier 1 (Small ~2 GB)**.<br>• Xây dựng **Benchmark Harness** tự động chạy các cấu hình thí nghiệm (E1 Join, E2 Scale, E3 Skew, E4 Partitioning), tự gọi Spark History REST API lưu kết quả ra CSV/JSON (`runtime`, `shuffle_read`, `shuffle_write`, `spill`, `task_p50/p95/max`).<br>• Khám phá thực tế các key gây skew nặng nhất trong tập OpenAlex đã tải. |
| **Ngày 5** | Hoàn tất ETL **Tier 2 & Tier 3 (Large)**; có kết quả chính thức **E1, E2, E4**. | • Hoàn tất nạp raw **Tier 3 (Large)** vào MinIO.<br>• Hỗ trợ tinh chỉnh K8s/Spark memory (`executor.memory`, `memoryOverhead`, `local-dir` chống đầy ổ `/tmp`) khi chạy Tier 3.<br>• Dựng trước các bộ dataset/view trên Trino cho Superset. | • Chạy ETL trên **Tier 2 (Medium)** và **Tier 3 (Large)** (tạo cả 3 layout phân vùng cho thí nghiệm E4).<br>• Chạy thí nghiệm chính thức **E1 (Join Strategy)**, **E2 (Data Scale S→M→L & Scale-out 1→2→3 nodes)**, và **E4 (Partitioning)**.<br>• Chụp lại màn hình Spark UI (SQL plan, DAG, Stages) cho từng thí nghiệm. |
| **Ngày 6** | Khóa sổ toàn bộ kỹ thuật: xong **E3 (Skew)**, **E5 (Fault Tolerance)** và **Dashboard**. | • Phối hợp chạy **E5 (Fault Tolerance)**: kill executor pod giữa phép join nặng ở Tier 3, ghi log `kubectl`, thời gian phục hồi, kiểm chứng checksum kết quả.<br>• Hoàn thiện **Dashboard Superset** (6–8 biểu đồ sạch, rõ cho 5 nhóm phân tích) + quay video backup demo. | • Chạy thí nghiệm chính thức **E3 (Skew)**: so sánh Baseline vs AQE Skew Join vs Manual Salting trên Tier 3, xuất biểu đồ phân phối task duration.<br>• Tổng hợp toàn bộ log thực nghiệm thành biểu đồ định lượng (Speedup, Shuffle bytes, Latency, Skew tail latency) bằng Python.<br>• *(Nếu dư thời gian tối Ngày 6)* Chạy 1 Stretch Goal nhẹ: **Bounded Citation PageRank (3–5 iterations)** bằng PySpark DataFrame. |
| **Ngày 7** | Hoàn thiện mọi Deliverables & diễn tập bảo vệ 15–20 phút. | • Rà soát file triển khai K8s (`k8s/`), viết **Reproducible Setup Guide (`README.md`)** rõ từng bước.<br>• Viết phần Kiến trúc, Distributed Storage, Fault Tolerance trong báo cáo + làm slide phần mình.<br>• Kiểm tra lại cluster ở trạng thái sẵn sàng live demo. | • Viết phần Data Model, Subset Strategy, Spark Execution Plans & Phân tích định lượng Shuffle/Skew/Scaling trong báo cáo.<br>• Làm slide phần phân tích & kết quả thực nghiệm.<br>• **Chạy thử (dry-run) bài thuyết trình 15–20 phút** + chuẩn bị câu trả lời cho các câu hỏi phản biện thường gặp. |

---

## 7. Quản Trị Rủi Ro Kỹ Thuật (Các Bẫy Kinh Điển Cần Tránh Ngay Từ Ngày 1)

> [!CAUTION]
> **5 rủi ro dễ làm "toang" tiến độ 1 tuần nhất và cách phòng tránh:**
> 1. **K8s ImagePull & JAR dependency hell:** Đừng tải JAR Iceberg/AWS từ Maven mỗi lần `spark-submit` (rất chậm và dễ lỗi mạng). Hãy đóng gói sẵn **1 custom Spark Docker image** chứa đầy đủ `iceberg-spark-runtime`, `hadoop-aws`, `aws-java-sdk-bundle` ngay Ngày 2 và phân phối lên 3 node.
> 2. **Tràn ổ đĩa do Spark Shuffle Spill & Download trung gian:**
>    - Downloader phải stream trực tiếp từ OpenAlex S3 sang MinIO (hoặc xóa file tạm ngay sau khi upload từng part).
>    - Mount `hostPath` ở phân vùng ổ cứng còn nhiều dung lượng cho `spark.local.dir` trên cả 3 node để không làm đầy root `/` của K3s.
> 3. **OOMKilled khi nổ (explode) bảng `work_authorships` & `work_citations`:**
>    - Một file `.gz` 200 MB có thể phình thành 1.5 GB JSON trong RAM. Thiết lập `spark.sql.files.maxPartitionBytes=64m` (hoặc `128m`), cấu hình `spark.executor.memoryOverhead` tối thiểu 20–25% RAM executor, và chỉ select đúng các cột cần thiết ngay lúc đọc raw JSON (projection pushdown).
> 4. **Self-join bùng nổ cực đoan (Cartesian explosion) ở bài báo CERN:**
>    - Khi làm mạng hợp tác liên viện, kiểm tra số lượng viện tối đa trên 1 bài báo. Đây chính là **mỏ vàng cho thí nghiệm E3 (Data Skew)**! Đừng xóa nó âm thầm — hãy đo nó ở Baseline (để thấy straggler task chạy lâu gấp 10–50 lần), rồi chứng minh hiệu quả của AQE Skew Join / Salting.
> 5. **Tải dữ liệu Tier 3 quá muộn:**
>    - Băng thông tải 15–20 GB từ S3 có thể mất vài giờ tùy mạng. Bắt đầu cho máy tải ngầm từ **Ngày 3** (sau khi đã khóa Manifest ở Ngày 1) để tới sáng Ngày 5 là có sẵn 100% dữ liệu trong MinIO.

---

## 8. Checklist Deliverables Phải Có Khi Nộp (Khớp 100% Đề Bài)

- [ ] **Git Repository** sạch, có `README.md` hướng dẫn tái lập từ đầu (`Reproducible Setup Guide`).
- [ ] **Deployment Configuration:** Toàn bộ YAML/Helm cho K3s (MinIO, Postgres, Iceberg REST, Spark, Spark History Server, Trino, Superset).
- [ ] **Architecture Diagram & ER Diagram** (giải thích rõ lý do chọn từng công nghệ).
- [ ] **Subset-Selection Rationale & Data-Quality Report** (các file manifest + thống kê bản ghi hợp lệ/lỗi/null).
- [ ] **Working End-to-End Demo & Superset Dashboard** (kèm video quay màn hình dự phòng).
- [ ] **Spark DAG / Execution-Plan Evidence** (`EXPLAIN FORMATTED` + ảnh chụp Spark UI cho Join Strategy & Skew).
- [ ] **Experiment Logs & Quantitative Results** (CSV/JSON log + biểu đồ cho đủ 5 thí nghiệm E1–E5 từ quy mô nhỏ đến lớn).
- [ ] **Final Technical Report & 15–20 Minute Presentation Slides.**
