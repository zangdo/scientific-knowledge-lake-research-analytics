# Data Model & Subset Strategy — OpenAlex Snapshot 2026-10-14

> **Phạm vi:** Ngày 1 — Thành viên B trong [`PROJECT_PLAN_7_DAYS.md`](./PROJECT_PLAN_7_DAYS.md): khảo sát JSON thực tế trên S3, chốt Subset-Selection Strategy + 4 file manifest, ER Diagram + DDL Iceberg.
>
> **Sản phẩm:**
> - `manifests/` — manifest đã đóng băng (4 tier works + dimensions) và `works_partition_profile.json`.
> - `src/openalex_lake/manifest.py` — công cụ sinh manifest tất định (`uv run openalex-manifest`).
> - `sql/ddl/silver.sql`, `sql/ddl/experiments.sql` — DDL Iceberg; đã chạy thử trên Spark 3.5.6 + Iceberg 1.9.2.

---

## 1. Kết Quả Khảo Sát OpenAlex S3 (2026-12-06)

### 1.1. Bố cục bucket đã thay đổi so với giả định trong kế hoạch
- Từ snapshot "Walden" (11/2025), dữ liệu nằm ở **`s3://openalex/data/jsonl/<entity>/updated_date=YYYY-MM-DD/part_NNNN.gz`**, kèm 1 bản sao **Parquet** ở `data/parquet/`. `legacy-data/` là bố cục cũ đã đóng băng.
- **Chỉ còn 1 manifest chung:** `data/jsonl/manifest.json` (và `data/parquet/manifest.json`), không còn `data/works/manifest` riêng từng entity.
- Snapshot hiện tại: **`2026-10-14`**, phát hành theo quý vào thứ Tư tuần thứ 2 của tháng 1/4/7/10. **Bản kế tiếp dự kiến 2027-01-13** và có thể thay thế các file → xem rủi ro ở Mục 2.4.

### 1.2. Kích thước các entity cần dùng

| Entity | Bản ghi | JSONL `.gz` | Số file | Ghi chú |
| :--- | ---: | ---: | ---: | :--- |
| `works` | 464,765,485 | 675.3 GB | 1,898 | File trung vị ~368 MB, tối đa 985 MB |
| `authors` | 101,066,311 | 74.1 GB | 517 | Parquet 50.7 GB; **chỉ các cột cần: 4.23 GB (8.3%)** |
| `institutions` | 143,455 | 0.200 GB | 83 | Lấy 100% |
| `sources` | 268,629 | 0.364 GB | 136 | Lấy 100% |
| `topics` | 4,516 | 0.007 GB | 6 | Lấy 100% |
| `subfields` / `fields` / `domains` | 252 / 26 / 4 | < 1 MB | 4 | Lấy 100% (cây phân cấp topic) |

→ Toàn bộ bảng dimension ≈ **0.57 GB** (kế hoạch ước < 300 MB, vẫn nhỏ, lấy đủ 100%).

### 1.3. Phát hiện ảnh hưởng tới thiết kế
1. **Mỗi phân vùng `updated_date` là một "đợt cập nhật" có nội dung rất khác nhau.** Lấy mẫu 3 file × 2 MB trên mỗi phân vùng ≥ 1 GB (`manifests/works_partition_profile.json`):
   - `2026-10-14` (mới nhất, 107 GB): ~50% bài năm > 2025, phần lớn là `dataset`.
   - `2026-10-10`: phần lớn là `book-chapter`. `2026-08-13`: 100% `xpac`, phần lớn `dataset`.
   - `2026-09-30`, `2026-10-06`, `2026-10-07`: 59–82% works "đạt chuẩn" (năm 2015–2025, loại bài nghiên cứu).

   → Chọn đúng theo câu "ưu tiên phân vùng mới nhất" sẽ ra tập lệch (dataset, năm 2026). Vì vậy chọn theo **tỷ lệ đạt chuẩn**, có lấy xen kẽ nhiều phân vùng (Mục 2).
2. **Lấy `authors` theo phân vùng gần như không join được:** chỉ **11 / 37,339 (0.03%)** tác giả của 1 file works mẫu nằm trong 1 file authors mẫu. Vì vậy chọn phương án *"lấy tập authors có tỷ lệ giao lớn với works đã chọn"* của kế hoạch: lấy **toàn bộ 101M authors từ bản Parquet, chỉ đọc các cột cần (4.23 GB)**, rồi Spark **semi-join** với `work_authorships.author_id` → tỷ lệ khớp ~100%.
3. **Băng thông là nút thắt** (đo từ mạng nhà Máy 2): 1 luồng ~1.7–2.1 MB/s; **8 range-GET song song ~7.4 MB/s**. Tier Large 20 GB ≈ 45–50 phút nếu tải song song, ≈ 3 giờ nếu tải tuần tự.
4. **Thống kê 1 file works mẫu** (22,700 works): tác giả/bài p50=3, p99=11, max=46; viện/bài max=19; `referenced_works` p50=0, p90=24; tối đa 3 topic/bài. Các bài siêu hợp tác (CERN) chưa xuất hiện trong mẫu nhỏ, sẽ đo lại trên tier Small/Large cho E3.

---

## 2. Chiến Lược Chọn Subset (Reproducible)

### 2.1. Quy tắc
1. **Dimensions:** lấy 100% `institutions`, `sources`, `topics`, `subfields`, `fields`, `domains` (JSONL) → `manifests/manifest_dimensions.json`, dùng chung cho mọi tier.
2. **Authors:** 100% file Parquet, chỉ đọc 9 cột (`id, orcid, display_name, works_count, cited_by_count, summary_stats, last_known_institutions, created_date, updated_date`) → semi-join trong Spark ETL. Nằm trong `manifest_dimensions.json` (`format: parquet`, `columns`).
3. **Works:**
   - Một work **đạt chuẩn** nếu `2015 ≤ publication_year ≤ 2025` **và** `type ∈ {article, review, conference-paper, preprint, book-chapter, letter}` **và** không phải `is_xpac` / `is_paratext`.
   - Profile mọi phân vùng ≥ 1 GB (3 file: đầu/giữa/cuối × 2 MB đầu file).
   - Giữ các phân vùng có tỷ lệ đạt chuẩn **≥ 0.30** (14 phân vùng), xếp hạng theo tỷ lệ giảm dần (hòa thì phân vùng mới hơn đứng trước).
   - Sắp file **xen kẽ giữa các phân vùng** (file thứ k của mỗi phân vùng theo thứ hạng), để mỗi tier trộn nhiều đợt cập nhật.
   - Lấy file tham lam và **lồng nhau** (micro ⊆ small ⊆ medium ⊆ large) cho tới trần dung lượng nén của từng tier (cận trên trong kế hoạch).
4. **ETL** (`openalex-silver --scope research`, mặc định) đưa vào Silver đúng tập works **đạt chuẩn** như trên, tức lọc năm `[2015, 2025]` như kế hoạch cộng loại bài. Works không đạt chuẩn vẫn nằm ở Bronze và được đếm theo từng lý do loại trong data-quality report. `--scope year` chỉ lọc năm (giữ mọi `type`) khi cần thêm khối lượng. Chi tiết: [`ETL_ANALYTICS_BENCHMARKS.md`](./ETL_ANALYTICS_BENCHMARKS.md).

### 2.2. Kết quả (snapshot 2026-10-14)

| Tier | Trần | Số file | `.gz` thực tế | Works | Ước tính works đạt chuẩn | Số phân vùng | Kế hoạch |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `micro` | 250 MB | 4 | 0.21 GB | 119,487 | ~48K | 2 | ~100–200K works ✓ |
| `small` | 2 GB | 7 | 1.88 GB | 865,285 | ~563K | 4 | ~1–1.5M (hơi thấp) |
| `medium` | 8 GB | 16 | 7.99 GB | 4,071,280 | ~1.98M | 10 | ~4–5M ✓ |
| `large` | 20 GB | 37 | 19.99 GB | 10,171,653 | ~4.80M | 14 | ~10–14M ✓ |

Cộng thêm cho mọi tier: dimensions 0.57 GB + authors (Parquet, chỉ các cột cần) 4.23 GB.

### 2.3. Tái lập
```bash
uv sync
# Dựng lại tier từ profile đã commit (chỉ tải 2 manifest của OpenAlex):
uv run openalex-manifest --profile manifests/works_partition_profile.json
# Hoặc profile lại từ đầu + đo dung lượng authors sau khi chỉ lấy các cột cần (~2 phút):
uv run --extra parquet openalex-manifest --measure-authors
uv run pytest      # test tính lồng nhau / không vượt trần / tất định của bộ chọn tier
```
Định dạng 1 file tier: `snapshot` (ngày + URL manifest gốc), `selection_rule`, `requires: ["manifest_dimensions.json"]`, `entities.works.files[] = {url, content_length, record_count}`, `totals`.

### 2.4. Rủi ro tái lập
- Snapshot ra theo quý nên **các URL đã ghim có thể biến mất sau 2027-01-13**. Cần tải xong Bronze vào MinIO trước ngày đó và coi Bronze là bất biến.
- Downloader nên **kiểm tra `content_length`** của từng file khớp manifest, và báo lỗi nếu snapshot `date` của manifest gốc khác `2026-10-14`.

---

## 3. Kiến Trúc Lớp Dữ Liệu

| Lớp | Nội dung | Định dạng | Ai tạo |
| :--- | :--- | :--- | :--- |
| **Bronze** | File gốc theo manifest, giữ nguyên đường dẫn `updated_date=.../part_NNNN` | JSONL `.gz` (works, dims), Parquet chỉ các cột cần (authors) | Downloader (A) |
| **Silver** | Bảng đã làm sạch, tách mảng lồng thành bảng cầu, ID chuẩn hóa | Iceberg (Parquet + zstd) | Spark ETL (B) |
| **Gold** | Bảng tổng hợp cho 5 nhóm phân tích và dashboard (`sql/gold/`, 15 bảng) | Iceberg | Spark SQL (B) |

**Đề xuất đường dẫn Bronze trên MinIO** (A chốt): `s3a://bronze/openalex/2026-10-14/jsonl/<entity>/updated_date=…/part_NNNN.gz` và `s3a://bronze/openalex/2026-10-14/parquet/authors/updated_date=…/part_NNNN.parquet`.

---

## 4. Mô Hình Dữ Liệu Silver

### 4.1. ER Diagram

```mermaid
erDiagram
    WORKS ||--o{ WORK_AUTHORSHIPS : "has"
    AUTHORS ||--o{ WORK_AUTHORSHIPS : "writes"
    INSTITUTIONS ||--o{ WORK_AUTHORSHIPS : "affiliates"
    WORKS ||--o{ WORK_INSTITUTIONS : "involves"
    INSTITUTIONS ||--o{ WORK_INSTITUTIONS : "participates"
    WORKS ||--o{ WORK_TOPICS : "tagged_with"
    TOPICS ||--o{ WORK_TOPICS : "categorizes"
    WORKS ||--o{ WORK_CITATIONS : "cites"
    WORKS ||--o{ WORK_CITATIONS : "cited_by"
    SOURCES ||--o{ WORKS : "publishes"
    TOPICS ||--o{ WORKS : "primary_topic"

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
        boolean is_xpac
        double fwci
    }
    AUTHORS {
        string author_id PK
        string display_name
        int works_count
        int cited_by_count
        int h_index
        string last_known_inst_id FK
    }
    INSTITUTIONS {
        string institution_id PK
        string display_name
        string country_code
        string type
        string ror
    }
    TOPICS {
        string topic_id PK
        string display_name
        string subfield_name
        string field_name
        string domain_id
        string domain_name
    }
    SOURCES {
        string source_id PK
        string display_name
        string type
        boolean is_oa
        boolean is_in_doaj
    }
    WORK_AUTHORSHIPS {
        string work_id FK
        int author_seq
        string author_id FK
        string institution_id FK
        string country_code
        string author_position
        int publication_year
    }
    WORK_INSTITUTIONS {
        string work_id FK
        string institution_id FK
        string country_code
        int publication_year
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

So với ER trong README/kế hoạch: **giữ nguyên toàn bộ tên cột cũ**, chỉ bổ sung cột. Thêm bảng cầu `WORK_INSTITUTIONS` (distinct work × institution), là đầu vào của self-join mạng hợp tác liên viện mà Mục 5.1 của kế hoạch đã gọi tên.

### 4.2. Độ chi tiết (grain) & phân vùng

| Bảng | Grain | Phân vùng mặc định (E4 Layout B) |
| :--- | :--- | :--- |
| `works` | 1 dòng / work | `publication_year` |
| `work_authorships` | 1 dòng / (work, tác giả thứ i, institution); tác giả không có viện → 1 dòng, `institution_id` NULL | `publication_year` |
| `work_institutions` | distinct (work, institution) | `publication_year` |
| `work_topics` | 1 dòng / (work, topic), ≤ 3 topic/work | `publication_year` |
| `work_citations` | 1 dòng / (citing, cited) từ `referenced_works` | `citing_year` |
| `authors`, `institutions`, `sources`, `topics` | 1 dòng / thực thể | không |

Các biến thể cho thí nghiệm (`sql/ddl/experiments.sql`, tạo bằng CTAS sau khi Silver đã có dữ liệu):
- **E4:** Layout A `works_unpartitioned`, `work_authorships_unpartitioned`; Layout C1 `works_by_year_domain`; Layout C2 `works_bucketed` / `work_authorships_bucketed` = `bucket(32, work_id)`.
- **E1(b):** `work_citations_bucketed` = `bucket(32, cited_work_id)` join với `works_bucketed` → storage-partitioned join (không shuffle).

### 4.3. Ánh xạ JSON → cột Silver (chính)

| Cột | Nguồn JSON | Biến đổi |
| :--- | :--- | :--- |
| `works.work_id` | `id` | bỏ tiền tố `https://openalex.org/` → `W…` |
| `works.publication_date` / `updated_date` | `publication_date` / `updated_date` | `to_date` |
| `works.is_oa`, `oa_status` | `open_access.is_oa`, `open_access.oa_status` | |
| `works.source_id` | `primary_location.source.id` | `S…`, NULL nếu không có source |
| `works.primary_topic_id`, `primary_{subfield,field,domain}_id` | `primary_topic.id`, `primary_topic.{subfield,field,domain}.id` | `T…`; subfield/field/domain chỉ giữ số |
| `work_authorships.*` | `authorships[i]` × `authorships[i].institutions[j]` | `posexplode` + `explode_outer`; `country_code` = `institutions[j].country_code`, nếu không có thì `countries[0]` |
| `work_institutions.*` | `authorships[].institutions[]` | distinct theo (work, institution) |
| `work_topics.*` | `topics[]` | `is_primary` = (`topics[].id` = `primary_topic.id`) |
| `work_citations.*` | `referenced_works[]` | `explode`; `citing_year` = `publication_year` |
| `authors.h_index`, `i10_index`, `two_yr_mean_citedness` | `summary_stats.{h_index, i10_index, 2yr_mean_citedness}` | |
| `authors.last_known_inst_id`, `last_known_country_code` | `last_known_institutions[0].{id, country_code}` | |
| `institutions.city`, `latitude`, `longitude` | `geo.{city, latitude, longitude}` | |
| `sources.host_organization_id` | `host_organization` | |
| `topics.{subfield,field,domain}_{id,name}` | `{subfield,field,domain}.{id,display_name}` | id chỉ giữ số |

### 4.4. Kiểm tra chất lượng dữ liệu (đã cài trong ETL → bảng `lake.silver.dq_report`, xem [`ETL_ANALYTICS_BENCHMARKS.md`](./ETL_ANALYTICS_BENCHMARKS.md) Mục 3.3)
- Khóa NULL / trùng: `work_id` (một work có thể nằm ở nhiều phân vùng không → kiểm tra trùng), `author_id` NULL (~0.5% trong mẫu).
- `publication_year` ngoài [2015, 2025]: đếm và loại khỏi Silver.
- Khóa ngoại mồ côi: `primary_topic_id ∉ topics`, `source_id ∉ sources`, `institution_id ∉ institutions`.
- Độ phủ semi-join authors: % `work_authorships.author_id` tìm thấy trong `authors`.
- Ghi số bản ghi Bronze → Silver từng bảng ra báo cáo chất lượng dữ liệu.

---

## 5. Khác Biệt So Với Kế Hoạch (Cần Nhóm Biết)

| Kế hoạch | Thực tế / Quyết định | Lý do |
| :--- | :--- | :--- |
| `s3://openalex/data/works/manifest` | `data/jsonl/manifest.json` (1 manifest chung) | Bố cục S3 mới từ 11/2025 |
| Dimension < 300 MB | ~0.57 GB | Số đo thực tế; vẫn lấy 100% |
| Ưu tiên phân vùng mới nhất | Xếp hạng theo tỷ lệ đạt chuẩn + lấy xen kẽ 14 phân vùng | Phân vùng mới nhất ~50% dataset năm 2026 (Mục 1.3) |
| Authors theo phân vùng tương ứng | Parquet 100% chỉ các cột cần (4.23 GB) + semi-join | Theo phân vùng chỉ khớp 0.03% |
| Bronze = JSONL `.gz` | Works/dims JSONL `.gz`; authors Parquet | Chỉ đọc cột cần, nên tải ít hơn khoảng 17 lần so với JSONL |
