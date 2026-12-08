# ETL, Analytics & Benchmark Harness — Thành viên B

> **Phạm vi:** phần Thành viên B trong [`PROJECT_PLAN_7_DAYS.md`](./PROJECT_PLAN_7_DAYS.md), Ngày 2 → 4: PySpark ETL Bronze → Silver → Gold, 5 nhóm truy vấn phân tích, khung benchmark tự động E1–E4. Mô hình dữ liệu và subset xem [`DATA_MODEL.md`](./DATA_MODEL.md).
>
> **Chưa làm (để Ngày 5–7, cần cluster):** chạy chính thức trên Small/Medium/Large trên K3s, phân tích `EXPLAIN`/DAG, vẽ biểu đồ, viết báo cáo.

---

## 1. Sản Phẩm

| Đường dẫn | Nội dung |
| :--- | :--- |
| `src/openalex_lake/etl/silver.py` | Job Bronze → Silver (`openalex-silver`) |
| `src/openalex_lake/etl/quality.py` | Kiểm tra chất lượng dữ liệu → bảng `lake.silver.dq_report` |
| `src/openalex_lake/etl/gold.py` + `sql/gold/0[1-5]_*.sql` | Silver → Gold (`openalex-gold`): 15 bảng cho 5 nhóm phân tích (Spark SQL) |
| `sql/analytics/trino/0[1-5]_*.sql` | 17 truy vấn Trino tương tác (dataset cho Superset) |
| `src/openalex_lake/bench/` | Khung benchmark (`openalex-bench`): `experiments.py` (danh mục case E1–E4), `metrics.py` (Spark REST API), `runner.py` (CLI) |
| `jobs/{silver,gold,bench}.py` | Entry point cho `spark-submit` trên K3s |
| `src/openalex_lake/{spark,bronze,schemas,resources}.py` | SparkSession + catalog Iceberg, ánh xạ manifest → Bronze, schema JSON tường minh, đọc file SQL |
| `tests/test_pipeline_units.py` | 13 test thuần Python (chạy được trên Windows): helper SQL, ánh xạ Bronze, công thức metric, **parse cú pháp** mọi file SQL Gold/Trino/case benchmark bằng `sqlglot` |
| `tests/test_spark_pipeline.py` | 3 test Spark end-to-end trên dữ liệu giả lập (`-m spark`, chạy trong VM) |
| `benchmarks/results-dev/micro/` | Kết quả chạy thử trên tier micro, `local[6]` trong 1 VM (Mục 6). **Không phải số liệu chính thức.** |

---

## 2. Cách Chạy

### 2.1. Local trong VM Linux (dev / kiểm thử)
Cần Java 17 + `uv`. Catalog `lake` kiểu Hadoop trên ổ local, Bronze là bản sao local:
```bash
export LAKE_WAREHOUSE=file:///data/lake/warehouse SPARK_MASTER='local[4]' SPARK_DRIVER_MEMORY=6g   # VM 4 vCPU / 10 GB
uv run --extra spark openalex-silver --tier micro --bronze-root file:///data/bronze/openalex/2026-10-14
uv run --extra spark openalex-gold
uv run --extra spark openalex-bench prepare --tier micro
uv run --extra spark openalex-bench run --experiments all --tier micro --repeat 3 --warmup 1 --verify
uv run --extra spark pytest -m spark -q          # 3 test end-to-end
```
- `--bronze-root s3a://openalex/data` đọc thẳng S3 của OpenAlex (ẩn danh, chậm), dùng để gỡ lỗi khi chưa có MinIO.
- Nếu máy mới chỉ có một phần file authors thì thêm `--authors-limit-files N` (khi đó `author_coverage` sẽ thấp, đúng như dự kiến).
- Các tier đã nạp có thể giữ song song bằng namespace riêng: `--namespace silver_small` (Silver), `--silver silver_small --gold gold_small` (Gold), `--silver silver_small --exp exp_small --tier small` (bench).

### 2.2. Trên K3s (`spark-submit`, cần A chuẩn bị)
```bash
spark-submit --master k8s://https://<MASTER_LAN_IP>:6443 --deploy-mode cluster \
  --conf spark.kubernetes.container.image=<spark-iceberg-image> \
  --conf spark.executor.instances=3 ... \
  local:///opt/app/jobs/silver.py --tier small
```
Dưới `spark-submit` code **không tự cấu hình gì**, chỉ dùng conf có sẵn. Cần A đưa vào image / `spark-defaults.conf`:

| Hạng mục | Giá trị |
| :--- | :--- |
| Mã nguồn | Repo copy vào `/opt/app` (có `jobs/`, `src/`, `sql/`, `manifests/`), hoặc `pip install .` (wheel đã kèm `sql/` + `manifests/`) |
| JAR | `iceberg-spark-runtime-3.5_2.12:1.9.2`, `iceberg-aws-bundle:1.9.2`, `hadoop-aws:3.3.4` + `aws-java-sdk-bundle:1.12.262` |
| Catalog | `spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog`, `.type=rest`, `.uri=<REST>`, `.io-impl=org.apache.iceberg.aws.s3.S3FileIO`, `.s3.endpoint=<MinIO>`, `.s3.path-style-access=true` |
| Extensions | `spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions` |
| S3A (đọc Bronze) | `spark.hadoop.fs.s3a.endpoint=<MinIO>`, `path.style.access=true`, key qua Secret (không commit) |
| Bronze | `LAKE_BRONZE_ROOT` (mặc định `s3a://bronze/openalex/2026-10-14`) hoặc `--bronze-root` |
| UI history | `spark.ui.retainedJobs=5000`, `spark.ui.retainedStages=20000`, `spark.sql.ui.retainedExecutions=2000` (harness đọc REST API của driver) |
| Ổ tạm | `spark.local.dir` → hostPath `/data/spark-local` (rủi ro #2 trong kế hoạch) |
| Trino | Đặt tên catalog là **`lake`** (`etc/catalog/lake.properties`) để tên bảng giống Spark: `lake.silver.*`, `lake.gold.*` |

---

## 3. ETL Bronze → Silver

### 3.1. Luồng xử lý
1. Lấy danh sách file từ `manifests/manifest_<tier>.json` + `manifest_dimensions.json`, đổi `s3://openalex/data/...` → `<bronze_root>/...` (giữ nguyên đường dẫn tương đối).
2. Dimension `institutions`, `sources`, `topics`: đọc JSONL với schema tường minh, chuẩn hóa ID, giữ bản mới nhất theo `updated_date`.
3. `works` (**1 lượt đọc JSON, 1 lần shuffle**):
   - Đọc JSON với **schema tường minh** (`schemas.py`, chỉ ~20 trường), không suy luận schema. Spark bỏ qua `abstract_inverted_index`, `locations`, `counts_by_year`, ...
   - Gắn lý do loại cho từng dòng: `null_id`, `year_out_of_range`, `type_excluded`, `xpac`, `paratext`, hoặc `ok`. Dòng bị loại được bỏ cột lồng nặng trước khi cache.
   - `repartition(work_id)` + `row_number` → mỗi `work_id` chỉ giữ bản có `updated_date` mới nhất (phiên bản mới nhất quyết định). Sau đó `persist(MEMORY_AND_DISK)`.
   - Từ bản cache sinh 5 bảng: `works`, `work_authorships` (`posexplode` + `explode_outer`), `work_institutions` (`array_distinct` trong từng work, không cần shuffle), `work_topics`, `work_citations`.
4. `authors`: Parquet chỉ đọc 9 cột, rồi **semi-join** với `author_id` của `work_authorships` vừa ghi.
5. Mỗi bảng được ghi bằng `writeTo(t).overwrite(true)` (thay toàn bộ, nguyên tử, 1 snapshot). Bảng tạo từ `sql/ddl/silver.sql` nên DDL là nguồn chân lý duy nhất. `--namespace silver_small` để giữ nhiều tier song song.
6. Đo số dòng, số file, dung lượng Iceberg từng bảng → chạy kiểm tra chất lượng → ghi báo cáo.

### 3.2. Phạm vi `--scope`
- **`research` (mặc định):** cùng quy tắc "đạt chuẩn" của manifest. Năm 2015–2025, `type ∈ {article, review, conference-paper, preprint, book-chapter, letter}`, không `is_xpac`, không `is_paratext`. Silver và Gold vì vậy chỉ chứa công bố nghiên cứu, thống nhất với cách chọn subset.
- **`year`:** chỉ lọc năm, giữ mọi `type` (dataset, ...). Dùng khi cần thêm khối lượng cho thí nghiệm hệ thống.

Số dòng bị loại theo từng lý do có trong báo cáo chất lượng dữ liệu.

### 3.3. Kiểm tra chất lượng (`lake.silver.dq_report`)
Mỗi lần chạy append 1 dòng / kiểm tra (`ok` / `warn` / `fail` / `info`) + 1 dòng `run_report` chứa toàn bộ báo cáo JSON:

| Nhóm | Kiểm tra | Ngưỡng |
| :--- | :--- | :--- |
| Bronze | số dòng đọc được; số dòng bị loại theo từng lý do; `duplicate_versions` | trùng ≤ 0 ok, ≤ 1% warn |
| Khóa | `works.pk_duplicates`, `work_institutions.pk_duplicates` | phải = 0 |
| Giá trị | `null_publication_date`, `negative_cited_by_count`, `null_primary_topic`, `null_source`, phân bố năm | |
| Khóa ngoại mồ côi | `source_id ∉ sources`, `primary_topic_id ∉ topics`, `institution_id ∉ institutions`, `topic_id ∉ topics` | ≤ 1% ok, ≤ 5% warn |
| Authors | `null_author_id`; `author_coverage` = % author của tier tìm thấy trong `authors` | coverage ≥ 99% ok |
| Citations | `cited_in_subset` = % trích dẫn trỏ vào work có trong lake | info |
| Skew | max institutions / authors trên 1 work + top 5 work lớn nhất | info, đầu vào E3 |

### 3.4. Thay đổi nhỏ so với `DATA_MODEL.md` Mục 4.3
- `doi` bỏ tiền tố `https://doi.org/`; `ror` bỏ `https://ror.org/`; `orcid` bỏ `https://orcid.org/`.
- `authors_count`, `institutions_distinct_count`, `countries_distinct_count`, `referenced_works_count` được **tính lại từ mảng** (khớp đúng với số dòng ở bảng cầu), không lấy trường có sẵn trong JSON.
- `subfields` / `fields` / `domains` không cần đọc riêng vì `topics` đã có đủ cây phân cấp.

---

## 4. Gold & 5 Nhóm Phân Tích

`openalex-gold` chạy tuần tự `sql/gold/01..05` (Spark SQL, `CREATE OR REPLACE TABLE ... AS SELECT`, Iceberg nguyên tử). Tham số: `--param end_year=2025 window_years=3 min_works=30 min_author_works=2`.

| Nhóm | Bảng Gold (`lake.gold.*`) | Truy vấn Trino (`sql/analytics/trino/`) |
| :--- | :--- | :--- |
| **1. Publications & Citations** | `pub_by_year_field` (năm × domain × field, p50/p90/p99), `citation_distribution` (p50…p999, tỷ lệ không được trích dẫn, tỷ trọng trích dẫn của top 1%), `citation_histogram` | `q1a`–`q1d` (`q1d` tính quantile trực tiếp trên Silver) |
| **2. Institution / Country & Collaboration** | `institution_output` (đếm thường + đếm phân số 1/n), `country_output`, `country_collaboration` (self-join cặp quốc gia) | `q2a`–`q2c` (ma trận hợp tác + chỉ số Salton chuẩn hóa theo quy mô) |
| **3. Topic Growth & Emerging Topics** | `topic_year`, `emerging_topics`: CAGR 3 năm theo **số bài** và theo **tỷ trọng trong năm** + ngưỡng tối thiểu `min_works` ở năm gốc, xếp hạng theo CAGR tỷ trọng | `q3a`, `q3b` |
| **4. Open Access & Sources** | `oa_by_year_domain` (gold/green/hybrid/bronze/diamond/closed), `top_sources` | `q4a`–`q4c` |
| **5. Multi-table Join & Graph** | `institution_topic_impact` (**join 5 bảng** works ⋈ work_authorships ⋈ authors ⋈ institutions ⋈ topics), `author_impact`, `institution_collab_edges` (**self-join** `work_institutions`), `institution_degree` (bậc / bậc có trọng số), `citation_flow` (work_citations ⋈ works ⋈ works, luồng trích dẫn field → field) | `q5a`–`q5e` (`q5e` = join 5 bảng chạy trực tiếp trên Trino) |

**Lưu ý khi diễn giải:**
- Manifest chọn các *đợt cập nhật* (`updated_date`), không phải mẫu ngẫu nhiên, nên số bài theo năm bị lệch. Vì vậy chỉ số emerging xếp hạng theo **tỷ trọng** trong năm thay vì số tuyệt đối.
- `citation_flow` chỉ gán nhãn được các trích dẫn mà work được trích dẫn nằm trong lake (xem `cited_in_subset`).

---

## 5. Khung Benchmark E1–E4

### 5.1. Cách đo 1 lần chạy
1. Đặt lại mọi conf mà thí nghiệm có thể đổi (`TOUCHED_CONFS`) về giá trị mặc định của phiên, rồi áp conf của biến thể.
2. Chạy `clearCache`, gán **job group riêng** cho lần chạy, chạy `spark.sql(q).write.format("noop")` (thực thi đầy đủ, không kéo kết quả về driver).
3. Đọc Spark REST API của driver (hoặc History Server qua `--history-url`) theo job group:
   - `/jobs` → `/stages/<id>` (mọi attempt, tính cả retry) → cộng các metric.
   - `taskSummary` → peak execution memory của task lớn nhất.
   - `taskList` của stage nặng nhất (theo `executorRunTime`) → phân phối thời gian task.
   - `/sql` → plan vật lý cuối cùng (sau AQE) + metric của node scan Iceberg.
4. Lưu kết quả:
   - `benchmarks/results/<tier>/runs.csv`, `runs.jsonl`.
   - `plans/<case>.txt` (`EXPLAIN FORMATTED` trước khi chạy + plan cuối từ UI).
   - Bảng Iceberg `lake.bench.runs`, để kết quả không mất khi pod driver kết thúc.

**Cột chính:** `wall_s`, `jobs/stages/stage_retries/tasks/failed_tasks`, `executor_run_s`, `executor_cpu_s`, `gc_s`, `input_bytes/records`, `shuffle_read/write_bytes/records`, `memory/disk_spill_bytes`, `peak_exec_mem_max`, `task_min/p50/p95/max_ms`, `stragglers`, `skew_ratio`, `joins`, `exchanges`, `broadcast_exchanges`, `skew_splits`, `files_scanned`, `files_skipped`, `bytes_scanned`, `throughput_rows_s`, `executors`, `executor_cores`, `result_rows`, `result_checksum`.

- **Straggler:** task có thời gian > 2 × median **và** dài hơn median ≥ 1 giây.
- **`skew_ratio`:** max / median thời gian task của stage nặng nhất.
- **`--verify`:** sau lần lặp cuối, tính `COUNT(*)` + tổng `xxhash64(*)` của kết quả (không phụ thuộc thứ tự dòng). Dùng để chứng minh các biến thể (và E5 kill pod) cho kết quả giống hệt nhau.

### 5.2. Danh mục case (`openalex-bench list`)

| Exp | Workload | Biến thể | Ý nghĩa |
| :--- | :--- | :--- | :--- |
| **E1a** | `work_authorships ⋈ institutions` | `smj` / `shj` / `bhj` | Large × Small: hint `MERGE` / `SHUFFLE_HASH` (tắt broadcast) / `BROADCAST` |
| **E1b** | `work_citations ⋈ works` | `smj` / `shj` / `spj` | Large × Large: 2 shuffle vs bảng `bucket(32, key)` hai phía + conf SPJ → **storage-partitioned join, không shuffle** |
| **E2** | `join5`, `inst_collab`, `cite_flow` | `default` | Cùng workload, đổi tier (`--silver` + `--tier`) hoặc số executor (`spark.executor.instances` khi submit, ghi vào `--label`). Speedup = T₁/Tₙ tính từ `wall_s` |
| **E3** | `inst_pairs` (self-join `work_institutions`), `author_pairs` (self-join `work_authorships`) | `baseline` (tắt AQE) / `aqe` (AQE skew join, `--skew-threshold`) / `salted` | Salting **chỉ các work nóng** (≥ `--hot-min` dòng): phía trái gán salt ngẫu nhiên trong `[0, --salt)`, phía phải nhân bản theo salt → mỗi cặp vẫn sinh đúng 1 lần (`--verify` kiểm chứng) |
| **E4** | `filter_year`, `filter_year_domain`, `point_lookup`, `join_authorships` | layout `A_unpartitioned` / `B_year` / `C1_year_domain` / `C2_bucket32` | Pruning (file quét / bị bỏ qua, byte quét), độ trễ, join không shuffle trên C2. `prepare` đo thời gian ghi (CTAS) từng layout; `run` ghi số file / dung lượng / file nhỏ (< 16 MB) của từng bảng |

- `openalex-bench skew-profile` (khám phá key gây skew, Ngày 4):
  - Đếm số dòng mỗi work.
  - Tính tổng số cặp k(k−1)/2 sinh ra và phần đến từ các work nóng.
  - Tái tạo đúng cách Spark chia shuffle (`pmod(hash(work_id), spark.sql.shuffle.partitions)`) để **dự đoán tải cặp của task nặng nhất / median** trước khi chạy E3.
- **E5 (A):** chạy 1 case E2 trên Large với `--verify`, kill pod executor giữa chừng. Harness ghi `stage_retries`, `failed_tasks`, `wall_s` và checksum để so với lần chạy bình thường.

### 5.3. Giả thuyết cần kiểm chứng trên Large (ghi vào báo cáo)
- **E3:** AQE tách partition skew dựa trên **kích thước byte của dữ liệu shuffle đầu vào**. Skew của self-join hợp tác lại nằm ở **đầu ra bùng nổ** (k² cặp từ vài trăm dòng nhỏ). AQE vì vậy có thể *không* nhận ra partition lệch, còn salting thì xử lý đúng chỗ. Kiểm chứng bằng cột `skew_splits` (AQE có tách hay không) và `task_max_ms`.
- **E1b:** `spj` phải có `exchanges` ít hơn `smj` 2 đơn vị, và `shuffle_read_bytes` của phép join ≈ 0.

---

## 6. Kết Quả Chạy Thử Tier Micro (2026-12-07, `local[6]`, 1 VM node-2 khi còn 6 vCPU)

> Mục đích là kiểm tra toàn bộ pipeline trên dữ liệu thật. **Không dùng số thời gian ở đây cho báo cáo** (1 JVM, không có mạng giữa các node, không có MinIO). Authors chỉ đọc 3/517 file nên coverage thấp là đúng như dự kiến.

### 6.1. Silver (`openalex-silver --tier micro --authors-limit-files 3`, ~105 s)

| | Giá trị |
| :--- | :--- |
| Bronze works đọc được | 119,487 dòng (4 file, 211 MB gzip) — manifest ước tính 47,999 đạt chuẩn (từ tỷ lệ lấy mẫu theo partition), thực tế 46,098 (lệch 4%) |
| Bị loại | năm ngoài 2015–2025: 64,550 · `type` ngoài nhóm nghiên cứu: 7,712 · xpac: 1,127 |
| Bản trùng `work_id` | 0 |
| Silver | `works` 46,098 · `work_authorships` 143,952 · `work_institutions` 46,670 · `work_topics` 135,075 · `work_citations` 382,702 · `institutions` 143,455 · `sources` 268,629 · `topics` 4,516 · tổng 24 MB (Parquet zstd) |
| Kiểm tra `ok` | PK không trùng, không thiếu `publication_date`, khóa ngoại mồ côi ≈ 0 (`institution_id`: 2 / 109,881) |
| Đáng chú ý | `author_id` null 6.1% (đặc điểm của OpenAlex, đã kiểm tra trên JSON gốc) · `null_primary_topic` 2.3% · `cited_in_subset` 0.09% (micro quá nhỏ để citation nằm trong lake) · `author_coverage` = 0 vì chỉ đọc 3/517 file authors |
| Skew | max 26 institutions / work, max 75 authors / work (micro chưa có "mega-paper") |

### 6.2. Gold (`openalex-gold`, ~47 s)
15 bảng đều có dữ liệu, ví dụ: `institution_output` 11,361 · `country_collaboration` 1,235 cặp · `topic_year` 18,082 · `institution_topic_impact` 23,729 · `institution_collab_edges` 26,395 · `author_impact` 5,254 · `emerging_topics` 3 (do `min_works=30` quá cao so với micro).

### 6.3. Benchmark (`prepare` + `skew-profile` + `run --experiments all --repeat 2 --warmup 1 --verify`, 107 dòng, 0 lỗi)

| Thí nghiệm | Kết quả kiểm tra harness |
| :--- | :--- |
| **Đúng đắn** | Mọi biến thể của cùng workload cho **cùng `result_rows` + `result_checksum`** (E1a, E1b, E3, E4) |
| **E1a** | `bhj`: 1 exchange (broadcast), shuffle 0.07 MB, so với `smj` / `shj`: 3 exchange, 2.9 MB |
| **E1b** | `spj`: **1 exchange thay vì 3, shuffle 0.02 MB thay vì 5.55 MB**. Storage-partitioned join hoạt động trên bảng `bucket(32)` |
| **E2** | Ở micro, Spark tự broadcast mọi bảng nhỏ (`BroadcastHashJoin:3` cho `join5`). Trên Small trở lên mới có SMJ thật |
| **E3** | Micro không có work nóng (`hot_works = 0`). `aqe` gộp 200 partition còn 6 task (0.4 s so với 2.6 s của `baseline`). `salted` chậm hơn vì chỉ tốn thêm chi phí. `skew-profile` dự đoán partition nặng nhất ≈ 3.1–3.5× median ngay cả khi không có key nóng |
| **E4 pruning** | `filter_year`: A quét 3/3 file · **B quét 1, bỏ 10** · **C1 quét 5, bỏ 50** · C2 quét 32/32. `point_lookup`: **C2 quét 1, bỏ 31** (bucket pruning theo `work_id`) |
| **E4 layout** | Số file `works`: A 3 · B 11 · C1 55 (file nhỏ nhất 11 KB) · C2 32. `join_authorships` trên C2: 1 exchange, shuffle 0.01 MB (SPJ) |

**Kết luận chạy thử:** pipeline Bronze → Silver → Gold → benchmark chạy trọn vẹn trên dữ liệu thật. Metric thu được đủ để trả lời E1–E4 (exchange, shuffle, phân phối thời gian task, file quét / bỏ qua, checksum). Số liệu chính thức cần đo trên cluster K3s với tier Small/Medium/Large (Ngày 5–6).
