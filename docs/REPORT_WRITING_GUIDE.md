# Hướng Dẫn Viết Báo Cáo Kỹ Thuật & Slide Bảo Vệ — Project 4

> **⚠️ ĐỌC TRƯỚC — cập nhật 2026-12-12:** tài liệu này viết trước đợt *Scale rerun*, nên **một số
> số liệu E1–E5 ở đây đã bị thay thế**. Bản chuẩn để viết báo cáo là
> **[`docs/REPORT_HANDOFF.md`](./REPORT_HANDOFF.md)** (số liệu chốt, ảnh 01–15, điều được/không
> được nói, checklist). Các điểm lệch quan trọng:
> - **E5:** dùng **E5b 12/12** (`stage_retries = 1`, `failed_tasks = 4`), không dùng bản 10/12
>   (exec-2 rảnh, `stage_retries = 0`).
> - **E3:** `skew_splits = 0` ở mọi run → AQE nhanh hơn nhờ **gộp partition (200 → 7)**, không
>   phải skew join; salted chậm hơn baseline.
> - **E1a:** dùng bản rerun 5 lần đo (SMJ 27,6 / SHJ 20,4 / BHJ 25,4 s).
> - **E2:** đã có đủ **4 tier** (`micro` bổ sung 12/12) + scale-out có kết quả âm ở 3 executor.
> - **Superset:** dashboard đã có (10 chart) — `docs/SUPERSET_DASHBOARD.md`.

> **Mục đích tài liệu này:** Hướng dẫn chi tiết cho thành viên nhóm (hoặc AI Agent trên máy viết báo cáo) tổng hợp toàn bộ kết quả thực nghiệm thật trên cụm 3 node K3s thành **Final Technical Report** và **Slide thuyết trình 15–20 phút** đạt chuẩn tiêu chí chấm điểm của đề bài `BDSP_6_Project_Topics_2026.pdf` (Project 4: *Scientific Knowledge Lake: Large-Scale Research Analytics*).
>
> **Giả định đầu vào:** Máy viết báo cáo đã:
> 1. `git pull` nhánh `main` mới nhất của repo.
> 2. Nhận file nén `gold_large_tables.zip` (gửi riêng qua email/Drive) và **giải nén 3 file CSV lớn** (`author_impact.csv`, `institution_collab_edges.csv`, `institution_topic_impact.csv`) vào đúng thư mục `benchmarks/results/large/gold/`.

---

## 1. Bản Đồ Dữ Liệu & Bằng Chứng Đã Thu Thập

Kiểm tra đủ các nguồn dữ liệu sau trước khi viết báo cáo và vẽ biểu đồ:

| Nhóm dữ liệu | Đường dẫn trong repo | Nội dung & Công dụng trong báo cáo |
| :--- | :--- | :--- |
| **Kết quả benchmark E1–E5** | `benchmarks/results/large/bench_runs.csv` | **141 bản ghi** (`138` runs E1–E4 với 1 warmup + 3 repeat, `--verify`; `3` runs E5 `label=E5_fault_tolerance`). Chứa đầy đủ `wall_s`, `shuffle_read_bytes`, `shuffle_write_bytes`, `memory_spill_bytes`, `disk_spill_bytes`, `task_p50_ms`, `task_p95_ms`, `task_max_ms`, `skew_ratio`, `files_scanned`, `files_skipped`, `bytes_scanned`, `joins`, `exchanges`, `result_rows`, `result_checksum`, và **`plan_final`** (Spark physical plan thật). |
| **Chất lượng dữ liệu (DQ)** | `benchmarks/results/large/silver_dq_report.csv` | Toàn bộ kết quả kiểm tra Data Quality tầng Silver (PK duplicates, null dates, orphan FK, author coverage, skew top works). |
| **15 bảng Gold (Analytics)** | `benchmarks/results/large/gold/*.csv` | Đủ 15 bảng Gold trên tập `large` (12 bảng nhẹ từ Git + 3 bảng nặng giải nén từ `gold_large_tables.zip`: `author_impact.csv`, `institution_collab_edges.csv`, `institution_topic_impact.csv`). Dùng để rút insight khoa học, vẽ biểu đồ phân tích và/hoặc nạp lại vào Superset local. |
| **Bằng chứng cụm 3 node K3s** | `benchmarks/results/large/evidence/cluster_nodes.txt`<br>`cluster_pods.txt`<br>`cluster_services.txt` | Chứng minh triển khai phân tán thật trên 3 máy vật lý (`k3s-node-1` `.244`, `k3s-node-2` `.241`, `k3s-node-3` `.242`, K3s `v1.37.3+k3s1`), MinIO 3-node, Trino 1 coordinator + 2 workers, Iceberg REST, Postgres, Spark History, Superset. |
| **Bằng chứng MinIO 3-node** | `benchmarks/results/large/evidence/minio_summary.txt` | Dung lượng thực tế trên 3 buckets: `bronze` (**779 objects, 22.16 GB**), `warehouse` (**1,282 objects, 3.00 GB**), `spark-logs` (**10 objects, 0.18 GB**). Tổng **2,071 objects / 25.34 GB**. |
| **Bằng chứng quy mô Iceberg** | `benchmarks/results/large/evidence/iceberg_row_counts.csv` | Số dòng chính xác trên 9 bảng Silver + `bench.runs`: **3.97M `works`**, **6.57M `authors`**, **14.99M `work_authorships`**, **52.24M `work_citations`**, **5.20M `work_institutions`**, **11.70M `work_topics`**. |
| **Bằng chứng Trino phân tán** | `benchmarks/results/large/evidence/trino_nodes.csv` | Chứng minh Trino 470 chạy phân tán với 1 coordinator + 2 active workers. |
| **Bằng chứng Spark History** | `benchmarks/results/large/evidence/spark_history_apps.json`<br>`spark_history_executors.json` | Danh sách 9 Spark applications và phân bổ executor/task trên IP của cả 3 node (`10.42.0.x`, `10.42.1.x`, `10.42.2.x`). |
| **Bằng chứng E5 Fault Tolerance** | `benchmarks/results/large/evidence/e5_fault_tolerance_log.txt` | Log driver thật chứng minh `Lost executor 2` khi force-kill pod giữa chừng → Spark K8s tự tạo `executor 3` phục hồi và chạy PASS `--verify`. |
| **Bằng chứng Superset** | `benchmarks/results/large/evidence/superset_db_setup.txt` | Log tạo kết nối `Trino Lake` (`trino://admin@trino.lake.svc.cluster.local:8080/lake`) trong Apache Superset 4.1.1 (`k8s/50-superset.yaml`). |
| **Tài liệu thiết kế & vận hành** | `docs/DATA_MODEL.md`<br>`docs/ETL_ANALYTICS_BENCHMARKS.md`<br>`docs/PROJECT_PLAN_7_DAYS.md`<br>`sync.md`<br>`k8s/` | Cơ sở lý thuyết, lược đồ dữ liệu, chiến lược chọn subset, manifest đóng băng, nhật ký sự cố thực tế (OOMKilled 137, TSC 10x clock drift, MinIO drive ordering, Superset `SUPERSET_PORT` env conflict) để viết phần Architecture & Operational Lessons. |

---

## 2. Khung Cấu Trúc Báo Cáo Bám Sát Tiêu Chí Chấm Điểm (Rubric)

Đề bài nhấn mạnh (*Instructor Note*): **Không chỉ chứng minh stack chạy được, mà phải giải thích ĐỊNH LƯỢNG tại sao hệ thống hành xử như quan sát dưới sự thay đổi của join strategy, skew, storage layout và lỗi phần cứng/pod.**

| Chương báo cáo | Tiêu chí chấm điểm tương ứng | Trọng số | Tài liệu & Dữ liệu cần trích dẫn |
| :--- | :--- | :---: | :--- |
| **Chương 1. Tổng quan & Bài toán** | Business Question & Scope | — | `docs/PROJECT_PLAN_7_DAYS.md`, `docs/DATA_MODEL.md` |
| **Chương 2. Kiến trúc hệ thống & Lưu trữ phân tán** | Distributed storage (**10%**) + Architecture justification | **10%** | `k8s/*.yaml`, `docker/spark/`, `evidence/cluster_*.txt`, `evidence/minio_summary.txt`, `evidence/trino_nodes.csv`, `sync.md` (sự cố thực tế & cách tối ưu) |
| **Chương 3. Chiến lược chọn Subset, Mô hình dữ liệu & Data Quality** | Data/model design (**15%**) | **15%** | `docs/DATA_MODEL.md`, `manifests/`, `evidence/iceberg_row_counts.csv`, `silver_dq_report.csv` (vẽ **ER Diagram** đầy đủ 9 bảng Silver + 15 bảng Gold) |
| **Chương 4. Phân tích dữ liệu khoa học (Mandatory Analytics)** | Analytical quality (**15%**) | **15%** | Toàn bộ **15 bảng `gold/*.csv`** (bao gồm 3 bảng lớn `author_impact`, `institution_collab_edges`, `institution_topic_impact`) + `sql/` |
| **Chương 5. Thực nghiệm Join, Execution Plan & Shuffle** | Large-scale joins (**20%**) + Execution-plan/performance analysis (**15%**) | **35%** | `bench_runs.csv` (**E1a, E1b, E2** + trích đoạn `plan_final` thật!), `evidence/spark_history_executors.json` |
| **Chương 6. Thực nghiệm Skew, Partitioning & Fault Tolerance** | Scalability, skew & fault-tolerance experiments (**15%**) | **15%** | `bench_runs.csv` (**E3, E4, E5**), `evidence/e5_fault_tolerance_log.txt` |
| **Chương 7. Dashboard & Serving (Trino + Superset)** | Dashboard (**5%**) | **5%** | `k8s/40-trino.yaml`, `k8s/50-superset.yaml`, `evidence/trino_nodes.csv`, `evidence/superset_db_setup.txt` + ảnh chụp biểu đồ / Superset dashboard |
| **Chương 8. Khả năng tái lập (Reproducibility) & Kết luận** | Report, reproducibility & presentation (**5%**) | **5%** | `README.md`, `NODE_SETUP_AND_SYNC.md`, `scripts/`, `pyproject.toml` |

---

## 3. Bảng Số Liệu Chuẩn Đã Kiểm Chứng (Dùng Đối Chiếu Khi Viết)

> **Lưu ý cho Agent viết báo cáo:** Khi phân tích `bench_runs.csv`, **loại bỏ dòng `is_warmup = true`** trước khi tính median/mean (chỉ dùng `n = 3` measured runs cho E1–E4, và `n = 1` cho E5 & `write_ctas`). Các con số dưới đây đã được tính trực tiếp từ `benchmarks/results/large/bench_runs.csv` để đối chiếu.

### 3.1. Quy mô dữ liệu tập `large` (3 quy đổi bắt buộc theo kế hoạch)
- **Raw compressed (`.gz` + projected `authors` Parquet trong MinIO `bronze`):** **22.16 GB** (779 files: 18.61 GB `works` JSONL.gz + ~0.57 GB `institutions`/`sources`/`topics` + ~2.98 GB `authors` Parquet đã lọc 9 cột từ 74 GB gốc trên OpenAlex S3).
- **Logical / Uncompressed JSON tương đương khi Spark giải nén:** ~110–130 GB JSON text (tỷ lệ nén gzip của JSONL ~6×).
- **Curated Iceberg Parquet (MinIO `warehouse`):** **3.00 GB** (1,282 files — bao gồm Silver + Gold + Exp layouts + Bench runs).
- **Số bản ghi Silver (từ `iceberg_row_counts.csv`):**
  - `silver.works`: **3,971,813**
  - `silver.authors`: **6,569,764**
  - `silver.work_authorships`: **14,990,926**
  - `silver.work_citations`: **52,240,847** (~52.24 triệu cạnh trích dẫn)
  - `silver.work_institutions`: **5,203,798**
  - `silver.work_topics`: **11,701,998**
  - `silver.institutions`: **143,455** | `silver.sources`: **268,629** | `silver.topics`: **4,516**

### 3.2. E1a & E1b — Join Strategy & Storage-Partitioned Join (35% trọng số cùng Execution Plan)

| Experiment | Workload | Variant | Median `wall_s` | Mean Shuffle Read | Files Scan / Skip | Max Skew | Physical Join Operator |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **E1a** | `authorships_x_institutions` | `bhj` | **26.01 s** | **0.4 MB** | 17 / 0 | 2.66 | `BroadcastHashJoin` |
| **E1a** | `authorships_x_institutions` | `shj` | **22.65 s** | 47.9 MB | 17 / 0 | 4.22 | `ShuffledHashJoin` |
| **E1a** | `authorships_x_institutions` | `smj` | **38.70 s** | 47.9 MB | 17 / 0 | 2.67 | `SortMergeJoin` |
| **E1b** | `citations_x_works` (52.2M × 3.97M) | `shj` | **92.57 s** | 618.5 MB | 22 / 0 | 2.67 | `ShuffledHashJoin` |
| **E1b** | `citations_x_works` (52.2M × 3.97M) | `smj` | **132.09 s** | 618.5 MB | 22 / 0 | 3.80 | `SortMergeJoin` |
| **E1b** | `citations_x_works` (52.2M × 3.97M) | `spj` | **98.32 s** | **0.1 MB** | 64 / 0 | 2.09 | `SortMergeJoin` (no `Exchange`!) |

- **Luận điểm kỹ thuật cần phân tích sâu:**
  - **E1a:** `bhj` triệt tiêu gần như 100% network shuffle (`0.4 MB` vs `47.9 MB`), nhanh hơn `smj` **1.49×** (tránh được cả shuffle lớn lẫn bước sort đắt đỏ). `shj` đạt `22.65s` (nhanh nhất ở E1a) vì bảng build `institutions` (143K dòng) vừa gọn trong RAM executor nên build hash table nhanh hơn chi phí driver broadcast qua Wi-Fi + không phải sort như `smj`.
  - **E1b:** Điểm sáng cực đắt giá cho báo cáo! **Storage-Partitioned Join (`spj`)** trên hai bảng Iceberg đồng phân vùng `bucket(32, work_id)` **loại bỏ hoàn toàn 99.98% shuffle mạng** (từ **618.5 MB** xuống còn **0.1 MB**, trong `plan_final` không còn node `Exchange hashpartitioning` trước `SortMergeJoin`), giúp nhanh hơn `smj` **1.34×** (`98.32s` vs `132.09s`) và giảm skew tail từ `3.80` xuống `2.09`. Tại sao `spj` (`98.32s`) chậm hơn nhẹ `shj` (`92.57s`)? Vì `spj` phải mở **64 file bucket** (so với 22 file của `shj`) đọc từ MinIO 3-node qua mạng Wi-Fi (chi phí HTTP/S3 open overhead bù trừ một phần lợi ích loại bỏ shuffle) — **đây là phân tích trade-off thực chiến đúng tinh thần Instructor Note!**

### 3.3. E2 — Heavy Multi-Table & Graph Joins (Baseline trên `large`)

| Workload | Median `wall_s` | Mean Shuffle Read | Files Scan | Max Skew | Operators |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `inst_collab` | **35.85 s** | 211.3 MB | 11 | 1.95 | `SortMergeJoin:1` |
| `cite_flow` | **158.55 s** | **1,456.8 MB** | 22 | 2.65 | `SortMergeJoin:2` |
| `join5` (5-table star/bridge) | **187.70 s** | 630.9 MB | 129 | 4.57 | `BroadcastHashJoin:2, SortMergeJoin:2` |

### 3.4. E3 — Data Skew Identification & Mitigation

| Workload | Variant | Median `wall_s` | Mean Shuffle Read | Max `skew_ratio` (`max/p50`) | Nhận xét định lượng |
| :--- | :--- | :---: | :---: | :---: | :--- |
| `inst_pairs` | `baseline` | 68.47 s | 219.5 MB | **6.82** | Straggler nặng do các bài báo mega-collaboration (nhiều viện cùng ký). |
| `inst_pairs` | **`aqe`** | **36.75 s** | 211.3 MB | **1.89** | **Nhanh gấp 1.86×**, kéo `skew_ratio` từ `6.82` xuống `1.89` (giảm 3.6×). |
| `inst_pairs` | `salted` (16-way) | 110.14 s | 262.8 MB | 5.34 | Chậm hơn do phải scan bảng nguồn 3 lần (`33` files vs `11`) + nhân bản 16× cho nhánh hot key. |
| `author_pairs` | `baseline` | 72.66 s | 323.5 MB | **7.98** | Skew rất nặng (`max` gấp ~8 lần `p50`). |
| `author_pairs` | **`aqe`** | **66.88 s** | 314.2 MB | **2.27** | **Kéo `skew_ratio` từ `7.98` xuống `2.27`** (giảm 3.5×) và giảm thời gian thực thi. |
| `author_pairs` | `salted` (16-way) | 146.56 s | 392.9 MB | 5.92 | Chi phí nhân bản 16× + đọc lặp (`33` files) trên cụm Wi-Fi vượt quá lợi ích chia tải. |

- **Luận điểm kỹ thuật:** Không phải cứ manual salting là thắng! Với phân bố lệch tự nhiên của OpenAlex trên cụm 3 node (6 cores), **AQE Skew Join** tự động tách động các partition vượt ngưỡng (`64 MB`) mà không nhân bản trước dữ liệu hay đọc lại bảng từ S3/MinIO, nên vượt trội hoàn toàn so với salting tĩnh 16-way.

### 3.5. E4 — Partitioning & Storage Layout Trade-offs

| Workload | `A_unpartitioned` | `B_year` | `C1_year_domain` | `C2_bucket32` | Thắng cuộc & Lý do (Pruning / Shuffle) |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`filter_year`** | 4.97 s (`1/10`) | **3.68 s (`1/10`)** | 4.50 s (`5/50`) | 33.40 s (`32/0`) | **`B_year`** nhanh nhất; `C2_bucket32` không prune được theo năm (scan cả 32 file → chậm gấp **9×**). |
| **`filter_year_domain`** | 9.02 s (`3/8`) | 7.28 s (`3/8`) | **3.72 s (`3/52`)** | 35.00 s (`32/0`) | **`C1_year_domain`** prune bỏ **52/55 file**, nhanh hơn `A` **2.4×** và nhanh hơn `C2` **9.4×**. |
| **`point_lookup`** (`work_id`) | 22.63 s (`11/0`) | 19.01 s (`11/0`) | 42.85 s (`31/24`) | **4.88 s (`1/31`)** | **`C2_bucket32`** prune bỏ **31/32 bucket** (chỉ đọc đúng 1 file!), nhanh hơn `C1` **8.8×** và `A` **4.6×**. |
| **`join_authorships`** | 61.44 s (`86.8 MB`) | **58.37 s (`86.8 MB`)** | 86.92 s (`82.2 MB`) | 85.28 s (**`0.0 MB`**) | **`C2_bucket32` triệt tiêu 100% shuffle (`0.0 MB`)**, nhưng `B_year` nhanh wall-time nhất do ít file (`22` vs `64`, tránh small-file S3 overhead). |
| **Chi phí ghi CTAS (`write_ctas`)** | `works`: 203.25 s (`0 MB`)<br>`wa`: 114.23 s (`0 MB`) | — | `works`: 140.59 s (`871.8 MB`) | `works`: **583.32 s (`1,050.4 MB`)**<br>`wa`: 212.77 s (`801.0 MB`)<br>`cite`: 263.10 s (`901.6 MB`) | Đánh đổi rõ ràng giữa **Write Amplification / Shuffle lúc ghi** (tạo bucket tốn ~2.9× thời gian ghi) và **lợi ích lúc đọc** (`point_lookup` nhanh 8.8×, SPJ loại bỏ shuffle). |

### 3.6. E5 — Fault Tolerance & Recovery (`label = E5_fault_tolerance`)
- **Kịch bản thí nghiệm:** Chạy lại toàn bộ 3 workload nặng của **E2** trên tập `large` với `--verify`, chủ động `kubectl -n lake delete pod openalex-bench-large-...-exec-2 --grace-period=0 --force` ngay khi bắt đầu batch.
- **Kết quả quan sát (trích từ `evidence/e5_fault_tolerance_log.txt` & `bench_runs.csv`):**
  - Driver phát hiện `Lost executor 2 on 10.42.2.34` (sau `spark.kubernetes.executor.missingPodDetectDelta=30000ms`), đánh dấu executor hỏng và tự động gửi yêu cầu tới K3s API tạo **`executor 3` (`10.42.2.35`)** thay thế.
  - Các task/partition bị mất được Spark DAGScheduler tự động re-schedule bằng lineage trên `executor 1` + `executor 3`.
  - **Cả 3/3 workload hoàn tất `status = ok` và vượt qua kiểm chứng toàn vẹn dữ liệu (`--verify` khớp `result_rows` & `result_checksum` 100% với bản baseline E2):**
    - `cite_flow`: **114.91 s** (`1,456.8 MB` shuffle)
    - `inst_collab`: **24.08 s** (`211.0 MB` shuffle)
    - `join5`: **199.43 s** (`630.5 MB` shuffle)
- *(Bonus thực tế từ `sync.md`):* Trong quá trình chạy xuyên đêm `E1–E4`, `k3s-node-2` còn từng gặp sự cố thật (Windows Update restart lúc 07:18), nhưng Spark vẫn tự chịu lỗi trên 2 node còn lại và hoàn tất trọn vẹn 138/138 runs mà không mất dữ liệu (nhờ commit cuốn chiếu từng run vào Iceberg `lake.bench.runs` trên MinIO 3-node erasure-coded).

---

## 4. Danh Sách Biểu Đồ & Sơ Đồ Nên Tạo Cho Báo Cáo & Slide

Agent viết báo cáo nên viết 1 script Python (`matplotlib`/`seaborn` hoặc `plotly`) đọc từ `benchmarks/results/large/` để xuất bộ hình ảnh chất lượng cao (300 DPI, PNG) chèn vào báo cáo + slide:

### A. Sơ đồ hệ thống (Mermaid / Draw.io / PlantUML)
1. **Architecture Diagram:** OpenAlex S3 → `openalex-download` (8/4 threads, PyArrow 9-col projection) → K3s 3-Node Cluster (MinIO 3-node / 6 erasure-coded drives) → Iceberg REST Catalog + Postgres → Spark 3.5.6 on K8s (`3 executors × 2 cores`, History Server) → Trino 470 (1 coordinator + 2 workers) → Apache Superset 4.1.1.
2. **Entity-Relationship Diagram (ERD):** 9 bảng Silver (`works`, `authors`, `institutions`, `sources`, `topics`, `work_authorships`, `work_citations`, `work_institutions`, `work_topics`) và luồng tổng hợp sang 15 bảng Gold.

### B. Biểu đồ thực nghiệm hệ thống (từ `bench_runs.csv`)
3. **Chart E1a & E1b:** Grouped bar chart so sánh `wall_s` và `shuffle_read_mb` giữa `bhj`, `shj`, `smj`, `spj` (làm nổi bật `spj` giảm shuffle `618.5 MB → 0.1 MB`).
4. **Chart E2:** Stacked/grouped chart so sánh `wall_s` & `shuffle_read_mb` của 3 workload nặng (`inst_collab`, `cite_flow`, `join5`).
5. **Chart E3 (Skew):** Dual-panel chart: (trái) `wall_s` Baseline vs AQE vs Salted; (phải) `skew_ratio` (`task_max_ms / task_p50_ms`) chứng minh AQE kéo skew từ `6.82 → 1.89` và `7.98 → 2.27`.
6. **Chart E4 (Partitioning):** 4-panel hoặc grouped chart cho `filter_year`, `filter_year_domain`, `point_lookup`, `join_authorships` kèm nhãn `files_scanned / files_skipped` và biểu đồ phụ `write_ctas` write cost.
7. **Chart E5 (Fault Tolerance):** So sánh `E2 baseline` vs `E5 (with executor kill)` kèm timeline sự kiện phục hồi (`kill exec-2` → detect 30s → spawn `exec-3` → `--verify` checksum khớp 100%).

### C. Biểu đồ phân tích dữ liệu khoa học (từ 15 file `gold/*.csv`)
8. **Xu hướng xuất bản theo năm & lĩnh vực** (`pub_by_year_field.csv`, `oa_by_year_domain.csv`): tỷ lệ Open Access tăng trưởng theo năm & lĩnh vực.
9. **Phân bố trích dẫn & Luồng trích dẫn liên lĩnh vực** (`citation_distribution.csv`, `citation_histogram.csv`, `citation_flow.csv`): phân bố đuôi dài (heavy-tailed / power-law) và heatmap `citation_flow`.
10. **Sản lượng quốc gia & Hợp tác quốc tế** (`country_output.csv`, `country_collaboration.csv`): Top 15 quốc gia & mạng lưới/cặp hợp tác lớn nhất.
11. **Chủ đề mới nổi (`emerging_topics.csv` + `topic_year.csv`)**: Top 10–15 chủ đề tăng trưởng mạnh nhất 2015–2025.
12. **Top Viện nghiên cứu, Nguồn xuất bản & Tác giả** (`institution_output.csv`, `institution_degree.csv`, `top_sources.csv`, và 3 bảng lớn từ `gold_large_tables.zip`: `author_impact.csv`, `institution_collab_edges.csv`, `institution_topic_impact.csv`).

---

## 5. Gợi Ý Phân Bố Slide Thuyết Trình (15–20 Phút, ~15–18 Slides)

| Phần | Số slide | Thời lượng | Nội dung trọng tâm |
| :--- | :---: | :---: | :--- |
| 1. Bài toán & Subset Strategy | 2 | 2 phút | OpenAlex scale, vì sao chọn tập `large` (22.16 GB raw / ~120 GB JSON / 52.24M citations), chiến lược giữ toàn vẹn join. |
| 2. Kiến trúc cụm 3 node & Lưu trữ | 3 | 3 phút | K3s 3 node, MinIO 3-node EC, Iceberg REST, Spark-on-K8s, Trino 2-worker, Superset; bài học vận hành (OOM 137 → 3×2 cores, TSC KVM clock, MinIO drive ordering). |
| 3. Mô hình dữ liệu & Data Quality | 2 | 2 phút | ERD 9 bảng Silver → 15 bảng Gold, kết quả `silver_dq_report.csv` (0 PK dup, 99.98%+ author coverage). |
| 4. Phân tích khoa học & Dashboard | 3 | 3 phút | Highlight insights từ 15 bảng Gold + ảnh chụp / demo Superset nối Trino. |
| 5. Thực nghiệm E1–E4 (Trọng tâm!) | 5 | 6 phút | E1a/E1b (BHJ/SHJ/SMJ/SPJ + Spark `plan_final`), E2, E3 (AQE vs Salting), E4 (Pruning vs Write Cost). |
| 6. Thực nghiệm E5 (Fault Tolerance) | 2 | 2 phút | Kill `exec-2` giữa chừng → `exec-3` phục hồi + checksum `--verify` 100% + câu chuyện thực tế Windows Update trên node-2. |
| 7. Kết luận & Q&A | 1 | 1–2 phút | Tổng kết trade-offs kiến trúc & trả lời phản biện. |

---

## 6. Checklist Kiểm Tra Trước Khi Nộp Bài

- [ ] Đã giải nén `gold_large_tables.zip` vào `benchmarks/results/large/gold/` và kiểm tra đọc được đủ 15 file CSV.
- [ ] Mọi bảng số liệu trong báo cáo đều khớp với `bench_runs.csv`, `silver_dq_report.csv`, `iceberg_row_counts.csv`, `minio_summary.txt`.
- [ ] Đã trích dẫn ít nhất 2–3 đoạn **`plan_final`** thật từ `bench_runs.csv` (so sánh `SortMergeJoin` có `Exchange` ở `smj` vs không có `Exchange` ở `spj`, và `AQEShuffleRead` / `CustomShuffleReader` ở `E3 aqe`).
- [ ] Có đủ ảnh biểu đồ E1–E5, biểu đồ phân tích Gold, Architecture Diagram, ER Diagram, và ảnh/demo Dashboard Superset.
- [ ] Báo cáo phân tích rõ **tại sao** (root cause & trade-offs), không chỉ liệt kê con số.
