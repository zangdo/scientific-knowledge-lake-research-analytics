# Bàn giao viết báo cáo — OpenAlex Knowledge Lake (Project 4)

> **Dành cho:** người viết báo cáo + slide (Máy 1 / Thành viên A).
> **Trạng thái dữ liệu:** đã chốt ngày **2026-12-12**. Mọi số liệu dưới đây lấy trực tiếp từ
> `benchmarks/results/{large,scale}/` trong repo, không phải số ước lượng.
> **Đọc kèm:** `docs/REPORT_WRITING_GUIDE.md` (bố cục + rubric), `sync.md` Mục 3 (nhật ký chạy),
> `docs/SUPERSET_DASHBOARD.md` (dashboard), `docs/SCALE_RERUN_PLAN.md` (thiết kế thí nghiệm).

---

## 0. TL;DR — 5 việc cần làm

1. `git pull` → đọc các file `.md` mới (quy ước `sync.md` §1).
2. Lấy **4 file dữ liệu lớn không nằm trong Git** (Mục 2) từ Google Drive.
3. Viết báo cáo theo bố cục Mục 5, **dùng đúng số ở Mục 3** (đã kiểm chứng, 0 cảnh báo).
4. Chèn ảnh theo bản đồ Mục 4 (`benchmarks/results/scale/screenshots/01–15`).
5. Đọc Mục 6 (**điều được nói / không được nói**) trước khi viết phần thảo luận.

---

## 1. Dữ liệu & code đã có trong Git

| Nhóm | Đường dẫn | Ghi chú |
| :--- | :--- | :--- |
| Benchmark `large` (E1–E5, 10–11/12) | `benchmarks/results/large/bench_runs.csv` (141 run, 1,1 MB) | nguồn cho E1a/E1b/E3/E4/E5 gốc |
| Benchmark scale (12/12) | `benchmarks/results/scale/bench_runs_scale.csv` (**111 run**) | E2 4 tier, scale-out, E5b, E4/E1a rerun |
| Toàn bộ run | `benchmarks/results/scale/bench_runs_all.csv` (**252 run**) | đối chiếu chéo |
| Bảng nghiệm thu | `benchmarks/results/scale/check_summary.txt` | **0 cảnh báo**; bảng A–D |
| Kích thước tier | `benchmarks/results/scale/tier_sizes.tsv` | **4 tier** × 7 bảng (số dòng + số file + bytes) |
| ETL runtime | `benchmarks/results/scale/etl_run_report_{micro,small,medium}.tsv` | small 1.059 s, medium 2.691 s |
| Log driver/executor | `benchmarks/results/scale/logs/*` | `*.driver.log`, `*.executors.csv`, `*.placement.txt`, `e5b-midshuffle-*.kill.json` |
| Bằng chứng cụm | `benchmarks/results/scale/evidence_{nodes,pods}.txt`, `benchmarks/results/large/evidence/` | 3 node Ready, pod placement, MinIO/Trino |
| Ảnh chụp | `benchmarks/results/scale/screenshots/01–15` | xem Mục 4 |
| Dashboard | `benchmarks/results/scale/superset_dashboard.txt` | dataset/chart ID + URL |
| Gold CSV (12 bảng nhẹ) | `benchmarks/results/large/gold/*.csv` | dùng cho phân tích khoa học |
| Code | `src/openalex_lake/`, `jobs/`, `scripts/`, `k8s/`, `docker/` | tái lập được |

## 2. File **không** đẩy lên Git (phải tải riêng)

Git chặn file > 100 MB và `.gitignore` loại 4 file Gold nặng. **Không có 4 file này thì phần
"phân tích khoa học" vẫn viết được** (dùng 12 CSV nhẹ còn lại + dashboard), nhưng nếu cần số
liệu chi tiết theo tác giả/viện thì phải lấy:

| File | Kích thước | Vì sao cần | Cách lấy |
| :--- | ---: | :--- | :--- |
| `benchmarks/results/large/gold_large_tables.zip` | **128,3 MB** | gói 3 CSV lớn đã nén (đã có sẵn) | Google Drive (link do Máy 2 gửi) |
| `gold/author_impact.csv` | 290,0 MB | top tác giả theo citations/h-index | trong zip trên |
| `gold/institution_collab_edges.csv` | 109,5 MB | mạng hợp tác viện–viện (E3/E5, G5) | trong zip trên |
| `gold/institution_topic_impact.csv` | 60,0 MB | tác động viện × chủ đề | trong zip trên |
| Raw OpenAlex `*.gz`, `*.parquet` | ~22 GB | không cần cho báo cáo | nằm trên MinIO, không đưa vào Git |

Cách dùng: giải nén 3 CSV vào `benchmarks/results/large/gold/` (đúng tên) rồi đọc như các CSV khác.
Các file đã nằm trong Git nhưng cũng khá nặng: `top_sources.csv` (22,5 MB),
`institution_output.csv` (10,4 MB), `institution_degree.csv` (5,7 MB) — **không cần tải thêm**.

> **✅ Đã kiểm chứng zip còn là bản hiện tại (2026-12-12):**
> - SHA256 từng file **trong zip trùng khít** file CSV đang có trong `benchmarks/results/large/gold/`
>   (`author_impact 9F6257A5…`, `institution_collab_edges 825356C7…`, `institution_topic_impact 3EB6F529…`).
> - Snapshot mới nhất của 3 bảng Iceberg tương ứng là **2026-12-10 19:01–19:02 UTC**; đợt rerun
>   11–12/12 **không** ghi lại Gold (chỉ tạo `silver_{micro,small,medium}` và bảng thí nghiệm `lake.exp`).
> - Row count khớp: `author_impact` **2.021.879**, `institution_collab_edges` **2.516.440**,
>   `institution_topic_impact` **390.005**.

---

## 3. Số liệu chốt (dùng nguyên văn)

### 3.1. E1a — Join strategy (tier `large`, 3 executor, 5 lần đo, cùng checksum `15171827180638225376`)

| Variant | Median wall | Task time tổng | Shuffle write | Join thực tế |
| :--- | ---: | ---: | ---: | :--- |
| SMJ | 27,6 s | 200,6 s | 47,9 MiB | `SortMergeJoin` |
| SHJ | **20,4 s** | 125,1 s | 47,9 MiB | `ShuffledHashJoin` |
| BHJ | 25,4 s | 94,3 s | 0,4 MiB | `BroadcastHashJoin` |

Kết luận: SHJ nhanh nhất trên workload này (bảng nhỏ, build hash table rẻ); BHJ gần nhất và
gần như không shuffle; SMJ chậm nhất vì phải sort 2 phía. Chênh SHJ–BHJ ~5 s là **trong nhiễu**.

### 3.2. E1b — Citations × Works (tier `large`, 3 executor, 3 lần đo)

| Variant | Median wall | Task time tổng | Shuffle write | Ghi chú |
| :--- | ---: | ---: | ---: | :--- |
| SMJ | 132,1 s | 711,4 s | 618,5 MiB | sort 2 phía 52M dòng |
| SHJ | **92,6 s** | 358,5 s | 618,5 MiB | build hash table từ bảng nhỏ |
| SPJ | 98,3 s | 475,0 s | **0,1 MiB** | bucket join, **bỏ hoàn toàn Exchange** |

Bằng chứng plan: `screenshots/12–13`. SPJ đọc `lake.exp.works_bucketed` **32 file splits** và
join trực tiếp không qua `Exchange`; SMJ có `Exchange` 52.240.847 records / 375,1 MiB.
→ SPJ chậm hơn SHJ ~6% về wall nhưng **rẻ hơn 3 bậc về shuffle**: đánh đổi "chuẩn bị dữ liệu
trước (bucket) để đọc nhanh về sau".

### 3.3. E2 — Data scale, 3 executor, median 2 lần đo (bảng A `check_summary.txt`)

| Workload | micro | small | medium | large | input rows (large) | shuffle large |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `join5` | 22,34 s | 50,39 s | 86,51 s | 212,61 s | 25.680.474 | 630,9 MiB |
| `inst_collab` | 9,67 s | 12,56 s | 20,40 s | 33,15 s | 5.203.798 | 211,3 MiB |
| `cite_flow` | 10,15 s | 41,93 s | 104,00 s | 189,41 s | 56.212.660 | 1.456,8 MiB |

- Hệ số co giãn `b` (wall ~ rows^b) medium→large: `join5` 1,03 (gần tuyến tính), `inst_collab`
  0,49, `cite_flow` 0,58 → chi phí cố định (driver, scheduler, broadcast) chi phối ở tier nhỏ.
- Tier `micro` (46.098 works) mọi query đều `BroadcastHashJoin`, shuffle ~0 → **mốc "vừa 1 máy"**.
- Dung lượng tier (`tier_sizes.tsv`): `works` 46.098 → 401.217 → 1.630.634 → **3.971.813**;
  `work_citations` 382.702 → 4.953.156 → 18.409.257 → **52.240.847**.

### 3.4. E2 — Scale-out (`large`, median 2 lần, checksum khớp cho cả 1/2/3 executor)

| Workload | 1 exec | 2 exec | 3 exec | S(2) | S(3) | E(3) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `inst_collab` | 29,94 s | **21,90 s** | 33,15 s | 1,37 | 0,90 | 0,30 |
| `cite_flow` | 186,53 s | **141,95 s** | 189,41 s | 1,31 | 0,98 | 0,33 |

**Đây là kết quả âm — phải viết đúng, không tô hồng.** Từ 2 → 3 executor **chậm đi**:
tổng task-time `inst_collab` 42,5 → 54,5 → 112,1 s; `cite_flow` 345,7 → 501,9 → 968,8 s;
task trung bình mỗi executor 6,6 s (x1) → 8,6–9,6 s (x2) → 13,4–19,5 s (x3). Nguyên nhân:
(1) shuffle 1,46 GiB đi qua **Wi-Fi dùng chung** giữa 3 máy; (2) executor trên `k3s-node-1`
chậm nhất (mean 19,45 s/task so với 13,42–15,63 s). Kết luận: **khi mạng là nút cổ chai, thêm
node làm giảm hiệu năng** — đúng giả thuyết H2 nhưng mạnh hơn dự đoán. Trình bày theo
*task-time + shuffle bytes*, không tuyên bố speedup dương.

### 3.5. E3 — Skew & AQE (tier `large`, 3 executor, 3 lần đo/variant)

| Workload | Baseline | AQE | Salted | Skew ratio (base→aqe) |
| :--- | ---: | ---: | ---: | ---: |
| `inst_pairs` | 68,47 s | **36,75 s** (1,86×) | 110,14 s | 6,58 → 1,63 |
| `author_pairs` | 72,66 s | **66,88 s** (1,09×) | 146,56 s | 4,66 → 1,82 |

- `skew_splits = 0` ở **mọi** run → AQE **không** kích hoạt skew join; cái giúp là
  **gộp partition** (`AQEShuffleRead ... coalesced`). Bằng chứng plan `screenshots/14–15`:
  baseline giữ **200 partition**, sort spill **12,7 GiB**; AQE coalesced còn **7 partition**,
  spill **64 MB** → giảm ~200×.
- Salting **tệ hơn baseline** (110 s vs 68 s) vì nhân bản shuffle (262,8 MiB vs 114,4 MiB):
  bài học "đừng salt khi skew chưa đủ nặng".

### 3.6. E4 — Partitioning (3 executor sau rerun; checksum trùng khít bản cũ)

| Workload | C1 (year×domain) | C2 (bucket 32) | Nhận xét |
| :--- | ---: | ---: | :--- |
| `point_lookup` | 32,66 s | **1,82 s** | C2 lợi 18× nhờ bucket pruning |
| `filter_year` | 4,14 s | 31,34 s | C2 chậm hơn: 32 bucket phải mở |
| `filter_year_domain` | 3,51 s | 37,55 s | như trên |
| `join_authorships` | 97,06 s | 90,19 s | tương đương, C2 **shuffle = 0** |

Ghi chú quan trọng: bản gốc 10/12 có một phần E4 chạy **2 executor** (node-2 bị Windows Update
restart), nên chỉ so **cùng 3 executor** (rerun) hoặc so theo `files_scanned`/`shuffle`.

Chi phí ghi (CTAS): `works` unpartitioned 203,3 s / 289 MB (11 file) → by-year-domain 140,6 s /
274 MB (55 file, **55 file nhỏ < 16 MB**) → bucket-32 583,3 s / 300 MB (32 file ~9,4 MB).
`work_authorships`: 114,2 s (271 MB) → bucketed 212,8 s (297 MB). → **Đánh đổi**: bucket giảm
shuffle khi đọc nhưng tăng thời gian ghi + sinh nhiều file nhỏ.

### 3.7. E5b — Fault tolerance (kill executor **giữa shuffle**, `cite_flow`, `large`, 3 executor)

| Chỉ số | Giá trị |
| :--- | :--- |
| Wall time | **234,20 s** (so với 189–200 s bình thường → +18–23%) |
| `stage_retries` | **1** |
| `failed_tasks` | **4** |
| Executor thay thế đăng ký sau | **46,3 s** |
| Stage 13 `attempt 1` COMPLETE sau | **60,5 s** |
| Driver `Succeeded` sau | 349,5 s |
| Checksum | khớp `17114437304017244094` |

Log: `benchmarks/results/scale/logs/e5b-midshuffle-043318.*`, ảnh `04`, `05`, `10`.

### 3.8. Dashboard (Chương 7)

- URL `http://192.168.1.242:30888/superset/dashboard/openalex-analytics-large/` (`admin/admin`)
- 2 KPI + 8 chart: **3,97 M công trình / 20,5 M trích dẫn**; top nước `CN` 407.108 > `US`
  389.333 > `ID` 318.664; OA share tăng theo năm; top nguồn `arXiv` 172.402 works.
- Dựng lại 1 lệnh: `python3 scripts/analytics/superset_dashboard.py`; chi tiết
  `docs/SUPERSET_DASHBOARD.md`, ảnh `screenshots/11`.

---

## 4. Bản đồ 15 ảnh (`benchmarks/results/scale/screenshots/`)

| # | File | Chứng minh điều gì | Dùng ở chương |
| --- | :--- | :--- | :--- |
| 01 | `01_spark_executors_x3_large.jpg` | 3 executor trên 3 node (`10.42.0/1/2.x`), mỗi node 1 executor | E2 scale-out, Kiến trúc |
| 02 | `02_spark_executors_x2_large.jpg` | 2 executor → địa chỉ 2 subnet khác nhau | E2 scale-out |
| 03 | `03_spark_executors_x1_large.jpg` | 1 executor duy nhất | E2 scale-out |
| 04 | `04_spark_e5b_executors_dead_and_replacement.jpg` | `exec-3` → `Dead`, executor mới thay thế | E5 |
| 05 | `05_spark_e5b_stages_failed_retry.jpg` | `13 (retry 1)`, 1 failed stage | E5 |
| 06 | `06_minio_buckets_3node.jpg` | 3 bucket `bronze/spark-logs/warehouse` trên MinIO 3-node | Lưu trữ |
| 07 | `07_minio_warehouse_tiers.jpg` | `silver`, `silver_small`, `silver_medium` (+ micro) | Data scale |
| 08 | `08_trino_cluster_overview.jpg` | Trino 470, **3 active worker** | Serving |
| 09 | `09_spark_history_apps.jpg` | danh sách app trong History Server | Benchmark |
| 10 | `10_spark_e5b_jobs.jpg` | timeline job E5b | E5 |
| 11 | `11_superset_dashboard_full.jpg` | dashboard 10 chart render đủ | Chương 7 |
| 12 | `12_spark_e1b_smj_dag.jpg` | SMJ: Exchange 375 MiB → Sort → SMJ | E1b |
| 13 | `13_spark_e1b_spj_dag.jpg` | SPJ: `works_bucketed` 32 splits, **không Exchange** | E1b |
| 14 | `14_spark_e3_aqe_dag.jpg` | AQE coalesced **7/200** partition, spill 64 MB | E3 |
| 15 | `15_spark_e3_baseline_dag.jpg` | Baseline 200 partition, spill **12,7 GiB** | E3 |

---

## 5. Bố cục báo cáo & slide

### 5.1. Báo cáo (theo `docs/REPORT_WRITING_GUIDE.md`)

| Chương | Nội dung | Nguồn số liệu | Ảnh |
| :--- | :--- | :--- | :--- |
| 1 | Giới thiệu, mục tiêu, phạm vi OpenAlex subset | `docs/DATA_MODEL.md`, manifest | — |
| 2 | Kiến trúc: K3s 3 node, MinIO 3-node EC, Iceberg REST, Spark-on-K8s, Trino, Superset | `k8s/`, `evidence_nodes/pods.txt` | 06, 08 |
| 3 | Mô hình dữ liệu: 9 bảng Silver → 15 Gold; DQ | `silver_dq_report.csv`, ERD | — |
| 4 | Pipeline ETL: Bronze→Silver→Gold; tiering | `etl_run_report_*`, `tier_sizes.tsv` | 07 |
| 5 | Thí nghiệm E1–E5 (trọng tâm) | Mục 3.1–3.7 | 01–05, 09–15 |
| 6 | Phân tích khoa học + dashboard | Gold CSV, dashboard | 11 |
| 7 | Serving layer Trino + Superset | `superset_dashboard.txt` | 08, 11 |
| 8 | Tái lập, bài học vận hành, kết luận | `README.md`, `sync.md` Mục 4 | — |

### 5.2. Slide 15–20 phút (chia theo guide)

| Phần | Phút | Nội dung chính |
| :--- | ---: | :--- |
| 1 | 2 | Bài toán + kiến trúc (1 sơ đồ, 1 câu "vì sao 3 node") |
| 2 | 3 | Data model + ETL + tier (bảng `tier_sizes`) |
| 3 | 3 | Phân tích khoa học: 3–4 insight + ảnh dashboard |
| 4 | 6 | **E1–E4**: bảng E1a/E1b, E2 scale + scale-out (nói rõ kết quả âm), E3 AQE vs salt, E4 pruning |
| 5 | 2 | E5 fault tolerance: timeline + checksum |
| 6 | 2 | Bài học + tái lập + Q&A |

---

## 6. Điều **được nói** / **không được nói**

**Được nói (có bằng chứng):**
- SHJ nhanh nhất E1a/E1b; SPJ rẻ nhất về shuffle (0,1 MiB) nhờ bucket.
- Scale-out 1→2 tăng tốc (1,31–1,37×); 2→3 **giảm** vì Wi-Fi + node-1 chậm (có task-time).
- AQE nhanh hơn baseline **vì gộp partition** (200 → 7), không phải vì skew join.
- Bucket-32 giúp point lookup 18× nhưng làm filter theo năm chậm hơn và tăng chi phí ghi.
- E5b: executor chết giữa shuffle → Spark retry stage, checksum vẫn đúng.

**Không được nói (sai/không có bằng chứng):**
- ❌ "Driver được ghim trên `k3s-node-3`" — driver thực tế luôn ở `k3s-node-1`
  (`spark.kubernetes.driver.nodeSelector.*` không có tác dụng — `sync.md` #23).
- ❌ "Scale-out tuyến tính 3 node" hoặc "3 executor nhanh nhất" — số liệu ngược lại.
- ❌ "AQE kích hoạt skew join / chia skew" — `skew_splits = 0`, plan chỉ `coalesced`.
- ❌ "Salting luôn cải thiện" — trong bộ dữ liệu này salting chậm hơn baseline.
- ❌ "E5 chứng minh recompute" nếu dẫn bản 10/12 (exec-2 rảnh, `stage_retries = 0`);
  **dùng E5b 12/12** (`stage_retries = 1`, `failed_tasks = 4`) mới đúng.
- ❌ So wall-time E4 giữa bản 2 executor và 3 executor như cùng điều kiện.
- ❌ "Micro/small/medium/large chạy cùng lúc" — chạy tuần tự, tier lồng nhau.

---

## 7. Tái lập (nếu cần chạy lại/kiểm tra)

```bash
# trên VM Master, trong tmux
./scripts/scale/00_preflight.sh
LARGE_VERIFY=1 EXTRA="e5b e4-c1c2 e1a-more" ./scripts/scale/run_all.sh
# bổ sung micro (nếu reset cụm)
TIERS=micro ./scripts/scale/10_build_tiers.sh
FORCE=1 ./scripts/scale/20_bench.sh e2-micro-x3 micro 3
FORCE=1 ./scripts/scale/40_export.sh
# dashboard
python3 scripts/analytics/superset_dashboard.py --base-url http://localhost:30888
```

Kiểm tra nhanh: `python3 scripts/scale/50_check.py benchmarks/results/scale/bench_runs_scale.csv`
→ phải in **CẢNH BÁO (0)**.

---

## 8. Checklist trước khi nộp

- [ ] Đã tải + giải nén `gold_large_tables.zip` (nếu dùng số liệu author/institution).
- [ ] Mọi bảng số trong báo cáo khớp Mục 3 (đặc biệt E2 dùng `check_summary.txt`, không tự tính lại từ CSV thô).
- [ ] E5 dùng **E5b**, không dùng bản 10/12.
- [ ] E3 mô tả đúng "coalesced partition", không nói skew join.
- [ ] Scale-out có 1 đoạn giải thích kết quả âm (Wi-Fi + node-1), không giấu.
- [ ] Ảnh 01–15 chèn đúng chỗ, có caption nêu số liệu chính.
- [ ] Dashboard: ảnh 11 + URL + tên 8 chart.
- [ ] Slide có 1 slide "bài học vận hành" (USB node-2, driver nodeSelector, Superset API).
- [ ] Ghi rõ phiên bản: K3s `v1.37.3+k3s1`, Spark `3.5.6`, Trino `470`, Superset `4.1.1`.
