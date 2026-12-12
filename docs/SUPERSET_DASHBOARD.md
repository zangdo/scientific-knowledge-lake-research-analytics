# Dashboard Superset (Chương 7)

Dashboard **`openalex-analytics-large`** nối Trino `lake` (Gold + Silver), dựng bằng
1 lệnh và tái lập được sau khi reset cụm.

- URL: <http://192.168.1.242:30888/superset/dashboard/openalex-analytics-large/>
- Đăng nhập: `admin` / `admin`
- Database: `Trino Lake` → `trino://admin@trino.lake.svc.cluster.local:8080/lake`

## Dựng lại

```bash
# trên VM Master (sau khi Trino + Superset đã lên: ./scripts/scale/40_export.sh)
python3 scripts/analytics/superset_dashboard.py --base-url http://localhost:30888
```

Script idempotent: chạy lại chỉ cập nhật dataset/chart/dashboard trùng tên, không tạo bản sao.
Nó đọc 17 truy vấn trong `sql/analytics/trino/*.sql` và tạo **virtual dataset** cho 8 truy vấn
dùng trong dashboard.

## Nội dung (2 KPI + 8 chart)

| # | Nhóm | Chart | Viz | Dataset |
| --- | --- | --- | --- | --- |
| 1 | KPI | Tổng số công trình (**3,97 M**) | `big_number_total` | `q1a_works_by_year_domain` |
| 2 | KPI | Tổng số trích dẫn (**20,5 M**) | `big_number_total` | `q1a_works_by_year_domain` |
| 3 | G1 | Công trình theo năm × lĩnh vực | bar stacked | `q1a_works_by_year_domain` |
| 4 | G1 | Đuôi dài trích dẫn p50/p90/p99 | line | `q1b_citation_long_tail` |
| 5 | G2 | Top 30 quốc gia theo số công trình | bar | `q2b_top_countries` |
| 6 | G3 | Xu hướng 5 chủ đề mới nổi | line | `q3b_emerging_topic_trends` |
| 7 | G4 | Tỷ trọng Open Access theo năm | area stacked | `q4a_oa_status_by_year` |
| 8 | G4 | Top tạp chí / nguồn | table | `q4c_top_sources` |
| 9 | G5 | Cặp viện hợp tác mạnh nhất | table | `q5a_top_institution_pairs` |
| 10 | G5 | Bậc liên kết của viện (top 25) | table | `q5b_institution_degree` |

Ảnh chụp: `benchmarks/results/scale/screenshots/11_superset_dashboard_full.jpg`.
Danh sách object + ID: `benchmarks/results/scale/superset_dashboard.txt`.

## Bài học vận hành (Superset 4.1.1)

1. **`dashboard_slices` không được tạo từ `position_json`.** PUT dashboard chỉ lưu layout;
   quan hệ dashboard↔chart phải gắn qua SQLAlchemy (`dashboard.slices = [...]`). Script làm
   bước này bằng `kubectl exec deploy/superset -- python -c ...`. Nếu thiếu, dashboard mở ra
   trống dù layout đúng.
2. **POST vào collection phải có `/` cuối** (`/api/v1/dataset/`). Thiếu `/` → Superset trả
   **308** và client dễ nhận trang HTML thay vì JSON.
3. **CSRF vẫn bắt buộc khi dùng JWT**: gọi `GET /api/v1/security/csrf_token/` rồi gửi
   `X-CSRFToken` cho mọi POST/PUT.
4. **PUT `/api/v1/dataset/{id}`** không nhận `database`/`schema` (immutable) — chỉ `sql`,
   `table_name`, `owners`.
5. Dashboard render **lazy** theo viewport: chụp full-page phải scroll qua hết trang trước,
   nếu không các chart dưới màn hình sẽ hiện spinner.

## Ghi chú số liệu

- `q1a/q1b` đọc Gold `pub_by_year_field` / `citation_distribution` của tier `large`
  (3.971.813 works) nên KPI khớp `iceberg_row_counts.csv`.
- `q2b` xếp theo `works` giảm dần; chart sort trục x theo alphabet nên cột cao nhất nằm ở
  vị trí **CN** (407.108), **US** (389.333), **ID** (318.664).
- `q5a/q5b` join `gold.institution_collab_edges` ↔ `silver.institutions` (143.455 viện).
- Toàn bộ chart chạy < 11 s trên Trino 1 coordinator + 2 worker.
