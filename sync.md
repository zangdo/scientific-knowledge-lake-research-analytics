# Sync Log — Nhật Ký Đồng Bộ 3 Node

> **Vai trò của file này:**
> - [`NODE_SETUP_AND_SYNC.md`](./NODE_SETUP_AND_SYNC.md) là **hướng dẫn chuẩn** (cài gì, cài thế nào) + bảng trạng thái chính thức (Mục 7).
> - `sync.md` (file này) là **nhật ký vận hành**: ai đã làm gì trên node nào, thông tin truy cập từng node, sự cố đã gặp & cách sửa, lệnh hay dùng.
>
> Người hoặc AI Agent nào bắt đầu làm việc trên bất kỳ máy nào: **đọc file này trước**, làm xong **ghi thêm 1 mục vào Mục 3**.

---

## 1. Quy Trình Đồng Bộ (Mỗi Phiên Làm Việc)

1. **Trước khi làm BẤT CỨ việc gì (bắt buộc với cả người và AI Agent):**
   - Pull về và liệt kê các file `.md` mới/bị sửa:
     ```bash
     # Git Bash
     old=$(git rev-parse HEAD); git pull --rebase; git diff --name-status "$old" HEAD -- '*.md'
     ```
     ```powershell
     # PowerShell
     $old = git rev-parse HEAD; git pull --rebase; git diff --name-status $old HEAD -- '*.md'
     ```
   - **Thấy file `.md` nào mới (`A`) hoặc bị sửa (`M`) → phải đọc ngay**, trước khi làm việc khác: file mới đọc toàn bộ, file sửa xem `git diff $old HEAD -- <file>`.
   - Sau đó đọc Mục 2 (thông tin truy cập node) và Mục 3 (nhật ký gần nhất).
2. **Trong khi làm:** gặp lỗi mới → ghi ngay vào Mục 4 (triệu chứng / nguyên nhân / cách sửa).
3. **Sau khi làm:**
   - Thêm 1 mục nhật ký vào **đầu** Mục 3 (mới nhất ở trên).
   - Cập nhật Mục 2 nếu thông tin truy cập thay đổi (IP, snapshot, ...).
   - Cập nhật bảng **Mục 7** trong `NODE_SETUP_AND_SYNC.md` nếu trạng thái node thay đổi.
   - `git add` → `git commit` → `git push`.
4. **Quy ước commit message:** `docs:` (tài liệu), `chore:` (cấu hình repo), `feat:` (manifest/code mới), `fix:` (sửa lỗi). Nhắc tên node khi liên quan, ví dụ `docs: mark k3s-node-3 ready for K3s join`.
5. **KHÔNG commit:**
   - Bí mật: K3s `node-token`, mật khẩu VM, `k3s.yaml`/kubeconfig (chứa chứng chỉ), access key MinIO.
   - Dữ liệu lớn: `.gz`, `.parquet`, ISO, `.vdi`.

---

## 2. Thông Tin Truy Cập Từng Node

> IP lấy qua DHCP nên **sẽ đổi** khi đổi mạng/router. Khi tập hợp 3 máy trên LAN chung, cập nhật lại cột IP.

| Node | Máy | VM (VirtualBox) | MAC Adapter 1 | IP LAN gần nhất | SSH / sudo | Snapshot | Repo trong VM |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `k3s-node-1` | Máy 1 | `D:\VMs\k3s-node-1` (**4 vCPU / 10 GB** / 120 GB) | `08:00:27:c2:5a:38` | **`192.168.1.52`** (DHCP, 2026-12-12; trước là `.244` ngày 10/12). Bridged qua `Intel(R) Wi-Fi 6 AX201 160MHz`, host `192.168.1.224` | Key `ed25519` từ Windows host; `bigdata` sudo `NOPASSWD` (`/etc/sudoers.d/bigdata`) | `clean-node-ready` | — |
| `k3s-node-2` | Máy 2 | `D:\VMs\k3s-node-2` (**4 vCPU** / 10 GB / 120 GB) | `08:00:27:21:43:45` | **`192.168.1.53`** (Wi-Fi `Giai Tich 4`, DHCP cấp lại 2026-12-12; trước đó `.241` từ 2026-12-10). NIC1 = **Bridged** qua card Wi-Fi `Killer(R) Wi-Fi 6 AX1650i` của Máy 2 (host Windows hiện `192.168.1.51`), đã xóa rule NAT `2222` → `ssh bigdata@192.168.1.53` | Key `ed25519` từ Windows host; `bigdata` sudo **không cần mật khẩu** (`/etc/sudoers.d/90-bigdata`) | `clean-node-ready` | `~/scientific-knowledge-lake-research-analytics` |
| `k3s-node-3` | Máy 3 (`DESKTOP-MHFC8K5`, remote) | `D:\VMs\k3s-node-2` (4 vCPU / 16 GB / 120 GB, hostname `k3s-node-3`, **`paravirtprovider=kvm` + `hpet=off`** từ 2026-12-10) | `08:00:27:49:0b:fc` | **`192.168.1.242` tĩnh** (từ 2026-12-10; trước đó DHCP, có lần cấp nhầm `.10`). Wi-Fi `Giai Tich 4`, host `192.168.1.239`. IP cũ `192.168.4.108` chỉ còn trong SAN chứng chỉ và qua `198.18.0.22` Cloudflare Tunnel | `bigdata` / `bigdata` (cloud-init `ssh_pwauth`), sudo `NOPASSWD` | *(chưa chụp)* | Host: `D:\Project4`; VM: `~/scientific-knowledge-lake-research-analytics` |

---

## 3. Nhật Ký Đồng Bộ (Mới Nhất Ở Trên)

### 2026-12-12 — Máy 2 — Bàn giao viết báo cáo: `docs/REPORT_HANDOFF.md` + rà soát file nặng
- **Tạo [`docs/REPORT_HANDOFF.md`](./docs/REPORT_HANDOFF.md)** cho người viết báo cáo/slide: bản đồ dữ liệu trong Git, danh sách file **không** đẩy lên được (kèm kích thước + cách lấy), **toàn bộ số liệu chốt** (E1a 5 lần đo, E1b, E2 4 tier + scale-out, E3, E4, E5b, dashboard), bản đồ **15 ảnh** `screenshots/01–15`, bố cục 8 chương + slide 15–20 phút, danh sách **điều được nói / không được nói**, lệnh tái lập và checklist nộp.
- **Đánh dấu cảnh báo đầu [`docs/REPORT_WRITING_GUIDE.md`](./docs/REPORT_WRITING_GUIDE.md):** file này viết trước đợt rerun nên số E1–E5 cũ; chỉ rõ 5 điểm phải dùng bản mới (E5b, E3 coalesced, E1a rerun, E2 đủ 4 tier, dashboard đã có).
- **File nặng không nằm trong Git** (đã bị `.gitignore` chặn, cần gửi qua Drive/email):
  `gold_large_tables.zip` **128,3 MB**, `gold/author_impact.csv` **290,0 MB**,
  `gold/institution_collab_edges.csv` **109,5 MB**, `gold/institution_topic_impact.csv` **60,0 MB**;
  raw OpenAlex `*.gz`/`*.parquet` ~22 GB (nằm trên MinIO).
  Đã push được (dưới ngưỡng 100 MB): `gold/top_sources.csv` 22,5 MB, `gold/institution_output.csv` 10,4 MB,
  `gold/institution_degree.csv` 5,7 MB, `scale/bench_runs_all.csv` 2,1 MB. Git pack hiện ~164 KiB + loose ~19 MiB, không có file nào > 100 MB trong lịch sử.
- **Kiểm chứng `gold_large_tables.zip` còn dùng được:** SHA256 trong zip **trùng khít** 3 CSV hiện có (`9F6257A5…`, `825356C7…`, `3EB6F529…`); snapshot gần nhất của `gold.author_impact` (12-10 19:01 UTC), `gold.institution_collab_edges` (19:02), `gold.institution_topic_impact` (18:56) → rerun 11–12/12 không ghi lại Gold; row count khớp **2.021.879 / 2.516.440 / 390.005**. Kết luận: **không cần nén lại zip**.

### 2026-12-12 — Toàn cụm 3 node — Bổ sung tier `micro` (đủ 4 tier) + Dashboard Superset (2 KPI + 8 chart)
- **Mục tiêu:** đóng 2 việc còn thiếu của gói lite: (1) tier `micro` để `tier_sizes.tsv` đủ **4 tier** theo §6 `docs/SCALE_RERUN_PLAN.md`; (2) dashboard Superset cho Chương 7 (trước đó `0 chart / 0 dashboard`).
- **Micro (05:56–06:26 UTC, 30 phút, `tmux micro` trên master):**
  - `TIERS=micro ./scripts/scale/10_build_tiers.sh` → ETL `silver_micro` 4 bảng fact (`works` 46.098; `work_authorships` 143.952; `work_institutions` 46.670; `work_citations` 382.702), dims + `authors` (115.348) chép bằng Trino; `[check-micro] works không có trong large = 0`.
  - `REPEAT=2 WARMUP=1 FORCE=1 ./scripts/scale/20_bench.sh e2-micro-x3 micro 3` → 6 run đo + 3 warmup, **driver Succeeded**, 7 phút.
  - `tier_sizes.tsv` regen đủ **micro/small/medium/large × 7 bảng = 28 dòng**: `works` 46.098 → 401.217 → 1.630.634 → 3.971.813; `work_citations` 382.702 → 4.953.156 → 18.409.257 → 52.240.847.
  - `40_export.sh` → `bench_runs_scale.csv` **111 run** (`+9` micro), `bench_runs_all.csv` **252 run**, `check_summary.txt` **0 cảnh báo**.
- **Kết quả micro (median 2 lần, 3 executor):** `join5` **22,34 s** (shuffle 0,2 MiB), `inst_collab` **9,67 s**, `cite_flow` **10,15 s**; cả 3 workload đều `BroadcastHashJoin` (dữ liệu nhỏ hơn ngưỡng `autoBroadcastJoinThreshold` 10 MB) và **không shuffle** — đúng kỳ vọng lý thuyết, là mốc đầu của đường `b` trong bảng A.
- **Dashboard Superset** (`scripts/analytics/superset_dashboard.py`, mới): 8 virtual dataset từ `sql/analytics/trino/*.sql` + **2 KPI + 8 chart** + dashboard `openalex-analytics-large` (published, 10/10 chart). Chi tiết & ảnh: `docs/SUPERSET_DASHBOARD.md`, `benchmarks/results/scale/superset_dashboard.txt`, `screenshots/11_superset_dashboard_full.jpg`.
- **Số liệu dashboard (tier large):** KPI **3,97 M công trình / 20,5 M trích dẫn**; G2 top nước `CN` 407.108 > `US` 389.333 > `ID` 318.664; G5 cặp viện mạnh nhất `Chinese Academy of Sciences ↔ University of Chinese Academy of Sciences` (9.846 works).
- **Bài học Superset 4.1.1 (đã ghi vào Mục 4 #24):** `position_json` **không** tạo quan hệ dashboard↔chart; POST collection phải có `/` cuối; JWT vẫn cần `X-CSRFToken`; dashboard render lazy theo viewport.

### 2026-12-12 — Toàn cụm 3 node (điều khiển từ Master `k3s-node-3`) — Chạy gói Scale rerun: E2 data scale + scale-out, E5b, E4 C1/C2, E1a
- **Chuẩn bị:** `git pull` lên `7b6e062`, `chmod +x scripts/scale/*`, preflight **0 FAIL** (3 node `Ready`; MinIO đúng thứ tự `minio-0→node-2`, `minio-1→node-3`, `minio-2→node-1`; image `openalex-spark:3.5.6` đủ 3 node; NTP `yes`; không có driver cũ). Sáng cùng ngày node-2 từng `NotReady` ~10 phút (xem Mục 4 #22).
- **Lệnh chạy** (trong `tmux scale` trên master, 01:06:35 → 05:35:19 UTC, **269 phút**):
  `LARGE_VERIFY=1 EXTRA="e5b e4-c1c2 e1a-more" ./scripts/scale/run_all.sh`
  (`LARGE_VERIFY=1` vì gói lite mặc định `0` → sẽ không có cột checksum ở bảng B).
- **Bước đã xong:** `preflight smoke build-tiers e2-large-x3 e2-medium-x3 e2-small-x3 e2-large-x2 e2-large-x1 drift-large-x3 e5b-midshuffle e4-c1c2 e1a-more export`; `e2-micro-x3` bỏ qua trong gói lite, **chạy bổ sung lúc 06:10–06:17 UTC ngày 12/12** (xem mục dưới).
- **ETL tier:** `small` 1.059 s (~17,6 phút; works stage 839 s), `medium` 2.691 s (~44,9 phút; works stage 2.364 s); viết 4 bảng fact bằng Spark, dims + `authors` chép bằng Trino (`AUTHORS_MODE=trino`). `authors` small dùng/tìm thấy = 976.061/975.975, medium = 3.242.871/3.242.500 (khớp sau anti-join).
- **A. Data scale (E2, 3 executor, median 2 lần đo):**
  | workload | micro | small | medium | large | exp_b (medium→large) |
  | :--- | ---: | ---: | ---: | ---: | ---: |
  | join5 | 22,34 s | 50,39 s | 86,51 s | 212,61 s | 0,43 → 1,03 |
  | inst_collab | 9,67 s | 12,56 s | 20,40 s | 33,15 s | 0,39 → 0,49 |
  | cite_flow | 10,15 s | 41,93 s | 104,00 s | 189,41 s | 0,69 → 0,58 |
  Shuffle tăng đúng bậc dữ liệu: join5 0,2/72,9/250,2/630,9 MiB; inst_collab 0,1/24,3/81,2/211,3 MiB; cite_flow 0,0/139,3/520,4/1.456,8 MiB. Không spill ở mọi run; tier `micro` mọi query đều `BroadcastHashJoin` (dữ liệu đủ nhỏ để broadcast).
- **B. Scale-out (large):** `inst_collab` T(1/2/3) = 29,94 / 21,90 / 33,15 s → S = 1,00 / **1,37** / **0,90**, E = 1,00 / 0,68 / 0,30. `cite_flow` = 186,53 / 141,95 / 189,41 s → S = 1,00 / **1,31** / **0,98**, E = 1,00 / 0,66 / 0,33. `checksum_ok = yes` cho **cả 1/2/3 executor**, trùng đúng checksum ngày 10/12 (`inst_collab -432893494549928132961`, `cite_flow 17114437304017244094`).
- **C. Drift (3 executor đầu vs cuối buổi):** `inst_collab` 33,15 → 35,53 s (**+7,2%**), `cite_flow` 189,41 → 200,45 s (**+5,8%**) — đạt ≤ 10%.
- **D. E5b (kill `exec-2` đúng lúc stage reduce đang đọc shuffle, `cite_flow` large):** `wall = 234,20 s`, **`stage_retries = 1`**, **`failed_tasks = 4`**, checksum khớp `17114437304017244094`, executors cuối = 3. Timeline: executor thay thế đăng ký sau **46,3 s**, stage 13 `attempt 1` `COMPLETE` sau **60,5 s**, driver `Succeeded` sau 349,5 s (`logs/e5b-midshuffle-043318.kill.json`). So với `cite_flow` 3-exec bình thường (~189–200 s) thì recompute + shuffle lại làm chậm ~18–23%.
- **E4 C1/C2 chạy lại với 3 executor** (`rerun:E4:exec=3`): checksum của **mọi** workload/layout trùng khít bản cũ (C1 và C2 đều ra cùng kết quả với A/B). `point_lookup` C2 chỉ **1,82 s** (cũ 4,88 s, lúc đó 2 executor + cache lạnh), C1 32,66 s (cũ 42,85 s); `join_authorships` C2 90,19 s, C1 97,06 s; `filter_year`/`filter_year_domain` C1 ≈ C2 ≈ 3,5–37,6 s; `shuffle = 0` cho C2 (bucket pruning) — giữ nguyên kết luận cấu trúc.
- **E1a thêm 5 lần đo** (`rerun:E1a:exec=3`, cùng checksum `15171827180638225376`): `smj` median **27,6 s** (cũ 38,7 s), `shj` **20,4 s** (cũ 22,65 s), `bhj` **25,4 s** (cũ 26,01 s); `shj` vẫn nhanh nhất, khoảng cách `bhj`–`shj` ~5 s.
- **Phát hiện phải nêu trong báo cáo (không phải lỗi script):** scale-out **không tăng tốc ở mức 3 executor**, thậm chí chậm hơn 1 executor (`inst_collab` 33,15 vs 29,94 s). Bằng chứng: tổng thời gian task tăng mạnh theo số executor (`inst_collab` 42,5 → 54,5 → 112,1 s; `cite_flow` 345,7 → 501,9 → 968,8 s) và thời gian task trung bình mỗi executor 6,6 s (x1) → 8,6–9,6 s (x2) → 13,4–19,5 s (x3). Nguyên nhân: shuffle 1,46 GiB đi qua Wi-Fi dùng chung + executor trên `node-1` chậm nhất (mean 19,45 s/task so với 13,42–15,63 s), tức **H2 đúng nhưng mạnh hơn dự đoán**: khi mạng là nút cổ chai, thêm node làm *giảm* hiệu năng. Vì vậy báo cáo nên trình bày scale-out theo *task time + shuffle* và giải thích, không tuyên bố speedup dương.
- **Sai lệch so với §6 của plan:** `tier_sizes.tsv` chỉ có **3 tier** (`small/medium/large`) vì `PROFILE=lite` bỏ `micro`; dòng `[check-small]` và `[check-medium]` đều `works không có trong large = 0`. → **Đã khắc phục cùng ngày:** chạy bổ sung micro lúc 06:10–06:26, `tier_sizes.tsv` giờ đủ 4 tier (xem mục nhật ký phía trên).
- **Driver Spark** luôn nằm trên `k3s-node-1` dù có `spark.kubernetes.driver.nodeSelector...=k3s-node-3` — giống hệt các app `large` ngày 10–11/12, nên số liệu vẫn nhất quán; khi viết báo cáo **không** nói "driver ghim node-3".
- **Kết quả:** `benchmarks/results/scale/` (94 file, ~10,7 MB) gồm `bench_runs_scale.csv` (**111 run** sau khi thêm micro), `bench_runs_all.csv` (**252 run**), `tier_sizes.tsv` (**4 tier**), `etl_run_report_{micro,small,medium}.tsv`, `check_summary.txt` (0 cảnh báo), `logs/*` (driver log, executors timeline, placement, command, kill.json, `micro_extra.out`), `evidence_*.txt`, `superset_dashboard.txt`. Trino (2 worker) + Superset đã bật lại sau export.
- **Ảnh chụp (Mục 7):** 15 ảnh trong `benchmarks/results/scale/screenshots/`: Executors của app x1/x2/x3 (1/2/3 node, địa chỉ `10.42.0.x`/`10.42.1.x`/`10.42.2.x`), E5b Executors (`exec-3` chuyển `Dead` lúc 11:38:56, `exec-4` thay thế), E5b Stages (`13 (retry 1)`, failed stage `INTERNAL_ERROR`), MinIO 3 bucket + `warehouse` (thấy `silver`, `silver_small`, `silver_medium`), Trino Cluster Overview (3 active worker), danh sách app Spark History, **`11_superset_dashboard_full.jpg`**, và 4 ảnh DAG/plan từ app `large` 10/12 (`spark-a03ccd24…`):
  - `12_spark_e1b_smj_dag.jpg` — `E1b.citations_x_works.smj` (query 72): 2 × `BatchScan`, `Exchange` 52.240.847 records / **375,1 MiB** shuffle write, `AQEShuffleRead` coalesced 11 partition, `Sort` → `SortMergeJoin`.
  - `13_spark_e1b_spj_dag.jpg` — `E1b.citations_x_works.spj` (query 94): `BatchScan lake.exp.works_bucketed` **32 file splits**, join **không có `Exchange`** phía trước → đúng bằng chứng SPJ bỏ shuffle.
  - `14_spark_e3_aqe_dag.jpg` — `E3.inst_pairs.aqe` (query 149): `Exchange` 200 partition → **`AQEShuffleRead` coalesced 7 partition** (105,9 MiB), sort spill chỉ **64 MB**.
  - `15_spark_e3_baseline_dag.jpg` — `E3.inst_pairs.baseline` (query 138): **không có `AQEShuffleRead`**, giữ 200 partition, sort spill **12,7 GiB** → giải thích định lượng vì sao AQE nhanh hơn (~37 s vs ~66 s).

### 2026-12-12 — `k3s-node-2` (Máy 2) — Bật lại VM, vào lại cụm với IP mới `192.168.1.53`
- VM tắt từ 2026-12-11 nên lease DHCP `.241` hết hạn; router cấp **`192.168.1.53`** (tìm bằng quét LAN + MAC `08-00-27-21-43-45`). Host Windows giờ là `192.168.1.51`.
- `k3s-agent` tự khởi động lại 4 lần trong lúc nhận IP mới (`NodeIPs changed`, `error getting node subnet`), rồi ổn định từ 00:41 UTC: node `Ready`, InternalIP và annotation flannel `public-ip` đều là `.53`, pod CIDR vẫn `10.42.2.0/24`. Ping qua VXLAN tới `10.42.0.0` (node-3) và `10.42.1.0` (node-1) đều thông.
- `/` `rw`, NTP đồng bộ sau khi restart `systemd-timesyncd`. Pod trên node-2: `lake/minio-0` (đúng node gốc theo `format.json`, lỗi #19), `lake/trino-worker`, `kube-system/svclb-traefik`, đều `Running`.
- 07:43 (giờ VN), ổ USB `D:` của Máy 2 lại rớt (lỗi #15; Event `Partition/Diagnostic` 1006, `exfat` 50 *Delayed Write Failed* trên `VBox.log`). Lần này VirtualBox tự **pause** VM thay vì để guest lỗi ghi. Đã `poweroff` + bật lại headless: `/` `rw`, ext4 `clean`, IP vẫn `.53`, node `Ready`, 3 pod `Running`. Sáng nay ổ còn rớt lúc 07:15:32, đúng 1 s sau khi rút sạc (`Kernel-Power` 105 `AcOnline=false`). Trên Máy 2, *USB selective suspend* đang **tắt khi cắm sạc** nhưng **bật khi chạy pin**, nên phải cắm sạc suốt buổi.
- **Máy 1:** SSH vào node-2 giờ là `ssh bigdata@192.168.1.53`. Nếu muốn giữ IP cố định như Master, có thể đặt IP tĩnh cho node-2 bằng netplan (cách ở lỗi #17).

### 2026-12-11 — Máy 2 (Thành viên B) — Kiểm chứng lại số liệu `large` + soạn kế hoạch & script chạy bổ sung Scale
- **Đã tính lại toàn bộ `bench_runs.csv` (141 runs) + `plan_final` + log E5 + Spark History.** Những điểm cần sửa khi viết báo cáo, so với `docs/REPORT_WRITING_GUIDE.md` §3:
  - **E3:** mọi run có `skew_splits = 0`, plan ghi `AQEShuffleRead ... coalesced` (không phải `skewed`). AQE nhanh hơn vì **gộp 200 partition còn ~7**: tổng thời gian task `inst_pairs` giảm từ 214 s xuống 120 s. Skew join **không kích hoạt**. `skew_ratio` giảm từ 6.82 xuống 1.89 chủ yếu do gộp partition. Kết quả này xác nhận giả thuyết ở `ETL_ANALYTICS_BENCHMARKS.md` §5.3: skew nằm ở đầu ra k² cặp, không ở kích thước byte đầu vào.
  - **E4:** khoảng 00:15–00:20 UTC ngày 11/12, node-2 bị Windows Update restart. Từ `point_lookup/C1` trở đi, app chỉ còn **2 executor / 4 core**: run `point_lookup/C1` r0 mất 337.8 s và có 2 failed task; `join_authorships/C1` và toàn bộ layout `C2` cũng chạy trong tình trạng này. Vì vậy **không so wall-time trực tiếp với A/B**. Dùng `executor_run_s` và `files_scanned` để so.
  - **E5:** app E5 chỉ có **2 executor**: ID 1 và 2, executor thay thế nhận ID 3. Lúc kill (00:53:23), exec-2 đang **rảnh**, task cuối của nó đã xong lúc 00:53:20. Vì thế `stage_retries = 0`, `failed_tasks = 0`, tức là **chưa có** FetchFailed hay tính lại theo lineage. Mới chứng minh được executor thay thế lên sau ~33 s và checksum khớp. Thời gian E5 so với E2 không so sánh được: E5 `cite_flow` chạy 2 executor mà chỉ mất 114.9 s, trong khi baseline 3 executor mất 158.6 s, nghĩa là môi trường dao động mạnh giữa các phiên.
  - **E1a:** `bhj` và `shj` ngang nhau trong mức nhiễu (trung bình 25.99 s và 25.77 s, n = 3).
  - **E2:** **thiếu data scale** (đề bài bắt buộc *"repeat ... on increasingly large subsets"*) và thiếu scale-out 1→2→3.
- **Đã soạn [`docs/SCALE_RERUN_PLAN.md`](./docs/SCALE_RERUN_PLAN.md) + `scripts/scale/`** (`run_all.sh`, preflight, sửa thứ tự MinIO, dựng `lake.silver_{micro,small,medium}`, E2 với x1/x2/x3 executor, drift check, E5b kill giữa shuffle, export, `50_check.py`).
- **Ngày 12/12:** Máy 2 điều khiển, script chạy trong `tmux` trên VM Master `k3s-node-3`. **Máy 1 và Máy 3 chỉ cần:** tạm dừng Windows Update, đặt chế độ không ngủ khi cắm sạc, tắt Docker Desktop, bật VM theo Mục 4.1 của plan (Master trước).
- Chưa chạy gì trên cụm (cụm đang tắt).

### 2026-12-11 — Máy 1 — Export kết quả `large` + bằng chứng cụm & viết `docs/REPORT_WRITING_GUIDE.md`
- **Export số liệu & bằng chứng cụm:** đã xuất toàn bộ `benchmarks/results/large/bench_runs.csv` (141 runs E1–E5), `silver_dq_report.csv`, 10 file bằng chứng cụm/MinIO/Trino/Spark History/Superset/E5 trong `benchmarks/results/large/evidence/`, và 12 bảng Gold nhẹ trong `benchmarks/results/large/gold/` lên GitHub.
- **3 bảng Gold lớn (`>= 60 MB`):** đã đóng gói vào `benchmarks/results/large/gold_large_tables.zip` (`128.3 MB`, đã thêm vào `.gitignore` cùng 3 file gốc `author_impact.csv`, `institution_collab_edges.csv`, `institution_topic_impact.csv`) để gửi riêng qua Google Drive/email. Bên máy viết báo cáo chỉ cần giải nén vào `benchmarks/results/large/gold/`.
- **Hướng dẫn viết báo cáo:** đã tạo [`docs/REPORT_WRITING_GUIDE.md`](./docs/REPORT_WRITING_GUIDE.md) với đầy đủ bản đồ file, bảng số liệu chuẩn đã kiểm chứng cho E1–E5, luận điểm kỹ thuật theo rubric Project 4, danh sách biểu đồ và cấu trúc slide 15–20 phút.
- **Trạng thái VM:** đã tắt an toàn `k3s-node-1` (`poweroff`).

### 2026-12-11 — Toàn cụm 3 node — Hoàn thành `large` Bronze/Silver/Gold + E1–E5 + Trino + Superset
- **Bronze `large`:** `openalex-download --tier large --workers 2 --s3-endpoint http://192.168.1.244:30900` hoàn tất đủ **779/779 files (`errors=0`)** trên MinIO 3-node. *(Sự cố `unexpected drive ordering on pool` sau khi Máy 3 reboot → xem Mục 4, lỗi #19; đã đặt lại đúng thứ tự pod `minio-0` → `node-2`, `minio-1` → `node-3`, `minio-2` → `node-1` theo `format.json`, giữ nguyên 100% dữ liệu).*
- **Tối ưu cấu hình Spark (`docker/spark/spark-defaults.conf`, `scripts/spark-submit-k8s.sh`):**
  - Sửa `spark.local.dir=/tmp/spark-scratch` (tránh trùng `mountPath /data/spark-local`), thêm `--overrides` cho `kubectl run` (K3s `v1.37.3` bỏ `--serviceaccount`), và cấu hình **3 executors × 2 cores** (`4g` heap + `1536m` overhead, `request.cores=1500m`) để chạy đều trên cả 3 node và tránh `OOMKilled` (`exit 137`) khi parse file `.gz` ~950 MB.
- **Silver & Gold `large`:**
  - `jobs/silver.py 3 --tier large`: `Succeeded` (`exit 0`) → `silver.works`: **3,971,813**, `silver.authors`: **6,569,764**, `silver.work_authorships`: **14,990,926**.
  - `jobs/gold.py 3`: `Succeeded` (`exit 0`) → đủ 15 bảng Gold trên `lake.gold`.
- **Benchmarks E1–E5 trên `large` (lưu tại `lake.bench.runs`):**
  - `jobs/bench.py 3 prepare --tier large` + `run --experiments all --tier large --repeat 3 --warmup 1 --verify`: **138/138 runs `ok`** (`E1a`: 12 runs, avg `31.63s`; `E1b`: 12 runs, avg `107.82s`; `E2`: 12 runs, avg `135.88s`; `E3`: 24 runs, avg `86.02s`; `E4`: 78 runs, avg `48.14s`).
  - **E5 (`E5_fault_tolerance`):** chạy E2 trên `large` với `--verify`, force-delete pod `exec-2` giữa chừng → Spark tự tạo `executor 3` phục hồi, **3/3 workloads PASS `ok`** (`cite_flow` `114.91s`, `inst_collab` `24.08s`, `join5` `199.43s`).
- **Trino & Superset:**
  - Scale lại `trino-coordinator` (1) + `trino-worker` (2) `Running`.
  - Fix `k8s/50-superset.yaml` (`enableServiceLinks: false`, `SUPERSET_PORT=8088` tránh K8s inject `SUPERSET_PORT=tcp://...`) và deploy `superset` (`admin`/`admin`, NodePort `:30888`, `/health` trả `OK`).

### 2026-12-11 — `k3s-node-2` (Máy 2) — Windows Update tự restart host, đã bật lại VM và vào lại cụm
- Khoảng 07:18 (giờ VN), Windows Update tự khởi động lại Máy 2. VM `k3s-node-2` tắt theo và VirtualBox không tự bật lại, nên node `NotReady`. Executor `exec-2` của job `openalex-bench-large` và pod `spark-submit-...` (client của `kubectl run`) đang chạy trên node-2 bị mất.
- Đã `startvm --type headless`. VM vẫn nhận `192.168.1.241`; host Windows giờ là `192.168.1.3` (trước `.240`). `/` `rw`, không có I/O error, soft lockup hay RCU stall.
- `k3s-agent` tự khởi động lại 1 lần ngay sau boot vì router đổi prefix IPv6 (`NodeIPs changed` → exit 1 → systemd restart), sau đó `Successfully registered node`. Node `Ready`, `v1.37.3+k3s1`, InternalIP `.241`.
- Đã restart `systemd-timesyncd` (NTP đồng bộ). Đồng hồ guest chạy đúng 1:1 so với host (host 20.9 s ↔ `/proc/uptime` 20.3 s, phần chênh là thời gian SSH). Node-2 để `paravirtprovider=default` nên guest Linux vẫn nhận `KVM`/`kvm-clock`, `tsc: Detected 2918.400 MHz`, không dính lỗi TSC như #18.
- Pod trên node-2 sau khi lên lại: `lake/minio-0`, `kube-system/svclb-traefik` và executor mới `openalex-bench-large-...-exec-2`, đều `Running`. Driver (ghim ở node-3) đã tự xin executor thay thế. **Máy 1** kiểm tra lại job `bench-large` qua log driver, vì phiên `kubectl run --rm -i` đã đứt cùng pod `spark-submit`.

### 2026-12-10 — `k3s-node-3` (Máy 3) — Gốc rễ thật: TSC bị nhận sai 10 lần; chuyển VM sang `paravirt=kvm`
- Sau khi reboot, `soft lockup` và `rcu ... self-detected stall` vẫn quay lại. Đo trực tiếp: trong 24.3 s thực, `/proc/uptime` nhảy 222 s, tức `CLOCK_MONOTONIC` chạy nhanh ~9-10 lần. Mọi lease kubelet hết hạn trước khi kịp gia hạn, nên node flapping, `kine` báo `keepalive ping failed` / `Slow SQL`, dù ping và SSH giữa các máy vẫn thông.
- Nguyên nhân: kernel log ghi `tsc: Fast TSC calibration failed` rồi `tsc: Detected 242.083 MHz processor`, trong khi host thật chạy `2419198622 Hz` (2419.198 MHz), đúng 10 lần. Đồng hồ monotonic sai kéo theo RCU watchdog, timer và toàn bộ điều phối của K3s. Đây mới là gốc của lỗi #17, không phải mạng LAN.
- Cách sửa (không tắt Hyper-V, không đổi vCPU): `VBoxManage modifyvm k3s-node-2 --paravirtprovider kvm --hpet off`. Guest nhận `Hypervisor detected: KVM`, `kvm-clock`, `tsc: Detected 2419.198 MHz processor`, `clocksource` là `kvm-clock`/`tsc`.
- Thử `clocksource=hpet` trong GRUB thì VM treo ở initramfs (console dừng ở `[sda] Attached SCSI disk`), nên đã xóa `/etc/default/grub.d/99-clocksource-hpet.cfg` và chạy `update-grub`; cmdline trở lại `console=tty1 console=ttyS0`.
- Kết quả: đồng hồ đúng 1:1, `dmesg` 0 `soft lockup`, 0 `RCU stall`, load average từ 14 xuống `1.3`, 3/3 node `Ready`, Trino 470 coordinator lên bình thường, NodePort `30818/30880/30900/31808` trả đúng từ Windows host.
- Còn lại: MinIO 3-node không ghép được pool, lặp lại `unexpected drive ordering on pool` (lỗi #16). Dữ liệu `bronze` 6.6 GB trên `disk1` của Master vẫn nguyên, nhưng cần thao tác trên cả 3 máy mới ghép lại được.

### 2026-12-10 — `k3s-node-3` (Máy 3) — VM soft lockup làm mất mạng; chuyển Master sang IP tĩnh `192.168.1.242`
- Master mất kết nối đột ngột. Console VM đầy `watchdog: BUG: soft lockup - CPU#x stuck`, `rcu: INFO: rcu_preempt self-detected stall on CPU`, `RCU GP kthread last ran ... jiffies ago`. Đây là lỗi NEM của VirtualBox khi host bật Hyper-V/WSL2 (Mục 4, lỗi #11), không phải mạng LAN.
- `VBoxManage controlvm k3s-node-2 acpipowerbutton` mất ~50 s mới xuống; bật lại headless. VM boot bằng kernel mới `6.8.0-155` (trước `6.8.0-147`).
- DHCP lần này cấp `192.168.1.10` thay vì `.242`, nên `k3s-node-1`/`k3s-node-2` thành `NotReady` (agent trỏ `https://192.168.1.242:6443`).
- Chuyển Master sang IP tĩnh: `/etc/netplan/50-cloud-init.yaml` đặt `192.168.1.242/24`, gateway `192.168.1.1`, DNS `192.168.1.1` + `1.1.1.1`; thêm `/etc/cloud/cloud.cfg.d/99-disable-network-config.cfg` (`network: {config: disabled}`) để cloud-init không ghi đè. `/etc/rancher/k3s/config.yaml` đặt `node-ip: 192.168.1.242` và `tls-san` cho `.242` + `198.18.0.22`.
- Kết quả: 3/3 node `Ready`, `INTERNAL-IP` Master `.242`, chứng chỉ API có SAN `.242`, 19 pod `Running`/`Completed`, API + NodePort `30900/30880/31808` truy cập được từ Windows host. NTP và DNS trong VM OK.
- Sau restart, lúc 10:14 `k3s-node-2` chuyển `NotReady` (`Kubelet stopped posting node status`) dù VM `.241` vẫn ping và mở SSH. Cần Máy 2 kiểm tra `/` còn `rw` không (lỗi #15) rồi `sudo systemctl restart k3s-agent`.
- **Rủi ro còn lại:** soft lockup có thể tái diễn vì host vẫn bật Hyper-V/WSL2. *(Đã xử lý dứt điểm ở mục log ngay trên: đổi `paravirtprovider=kvm`, không cần tắt Hyper-V.)*

### 2026-12-10 — Toàn cụm 3 node — K3s 3-node Ready + MinIO 3-node + Trino 2-worker + `micro` Bronze xong
- **Join cluster:** `k3s-node-1` (`192.168.1.244`) và `k3s-node-2` (`192.168.1.241`) đã join vào Master `k3s-node-3` (`192.168.1.242`), `kubectl get nodes` cả 3 node đều `Ready` (`v1.37.3+k3s1`).
- **Đồng bộ image:** đã export/import `openalex-spark:3.5.6`, `alpine/minio:RELEASE.2025-10-15T17-29-55Z`, và `trinodb/trino:470` qua LAN vào containerd của cả 2 worker (`k3s-node-1`, `k3s-node-2`).
- **Dịch vụ trong namespace `lake`:**
  - Nâng cấp MinIO từ 1-node lên **3-node distributed** (`k8s/10-minio-3node.yaml`, xóa metadata 1-node cũ trên `/data/minio/disk{1,2}` để format sạch 6 drives erasure-coded) + chạy `15-minio-init-buckets.yaml` tạo xong 3 buckets (`bronze`, `spark-logs`, `warehouse`).
  - Scale `trino-worker` lên **2 replicas** (`k3s-node-1`, `k3s-node-2`). Toàn bộ 10 pod trong `lake` đều `Running` (hoặc `Completed` cho init job).
  - Lưu `~/.kube/config` trên Windows Máy 1 trỏ `192.168.1.242:6443` (`kubectl` chạy trực tiếp từ Windows).
- **Tải Bronze `micro`:** chạy `uv run --extra download openalex-download --tier micro --workers 4 --s3-endpoint http://192.168.1.244:30900` → **`746/746` files, `transferred=3.74 GB`, `errors=0`** (đã có đủ toàn bộ dimension tables + `authors` 9 cột + `micro` `works` trong MinIO; các tier `small`/`medium`/`large` sau này sẽ tự skip dimension).
- **Tiếp theo:** chạy smoke test `jobs/silver.py` & `jobs/gold.py` trên tier `micro`, sau đó tăng dần lên `small` → `medium` → `large` và chạy benchmark E1–E5 + Superset.

### 2026-12-10 — `k3s-node-2` (Máy 2) — `NotReady` do ổ USB rớt kết nối, đã khôi phục
- Khoảng 11:01 (giờ VN), Máy 1 báo `k3s-node-2` `NotReady`. Nguyên nhân: ổ `D:` của Máy 2 (SSD gắn ngoài USB, exFAT, chứa VM) rớt kết nối lúc 11:01:33–35 → VM lỗi ghi đĩa → `/` thành chỉ đọc (Mục 4, lỗi #15).
- Đã `poweroff` + bật lại headless. Kiểm tra: `/` `rw`, ext4 `clean`, không còn I/O error, IP vẫn `192.168.1.241`, `k3s-agent` `active` và tự đăng ký lại node, flannel `10.42.2.0/24` lên, pod `lake/minio-0` + `svclb` `Running` trên node-2.
- SSH key `k3s-cluster-admin` của Máy 1 đã có trong `~/.ssh/authorized_keys` của `bigdata` → Máy 1 chép image sang được.
- **Lưu ý cho cả nhóm:** `minio-0` đang nằm trên node-2, tức dữ liệu MinIO của node này nằm trên ổ USB của Máy 2. Nếu ổ rớt lần nữa khi đang chạy benchmark, node-2 sẽ `NotReady` và job hỏng → khi đó cần chạy lại.

### 2026-12-10 — `k3s-node-2` (Máy 2) — Đã join cụm K3s (agent `v1.37.3+k3s1`)
- Chạy lệnh join do Máy 1 gửi (`K3S_URL=https://192.168.1.242:6443`, token lấy từ Master, **không ghi vào repo**), `--node-name k3s-node-2`.
- Trước khi join đã kiểm tra: ping Master 4 ms, `https://192.168.1.242:6443/ping` → `pong`, `sha256(/cacerts)` trùng phần hash `K10…` của token, kênh `stable` của `get.k3s.io` = `v1.37.3+k3s1` (cùng bản Master), `ufw` tắt, swap tắt, NTP đã đồng bộ.
- Kết quả: `k3s-agent` `active` + `enabled` (tự chạy khi bật VM), log `Successfully registered node "k3s-node-2"`, flannel lên (`flannel.1` `10.42.2.0/32`, `cni0` `10.42.2.1/24`), pod `svclb` (`lb-tcp-80`, `lb-tcp-443`) `Running`, không có lỗi sau khi đăng ký.
- **Còn chờ:** Máy 2 thêm tay SSH key `k3s-cluster-admin` của Máy 1 để Máy 1 chép image `openalex-spark:3.5.6` sang. Máy 1 kiểm tra `kubectl get nodes -o wide` thấy `k3s-node-2` `Ready`.

### 2026-12-10 — `k3s-node-3` (Máy 3) — Đã lên LAN `Giai Tich 4`: **`192.168.1.242`**, Master phục vụ đúng IP LAN
- Host `DESKTOP-MHFC8K5` bắt Wi-Fi `Giai Tich 4` (`192.168.1.239/24`, gateway `192.168.1.1`); NIC1 của VM `k3s-node-2` vẫn là **Bridged** qua `Intel(R) Wi-Fi 6E AX211 160MHz`.
- VM đang chạy từ 2026-12-08 nên giữ IP cũ `192.168.4.108` và không có địa chỉ trong `192.168.1.0/24`. Không cần reboot: `VBoxManage controlvm k3s-node-2 setlinkstate1 off`, đợi 4 s, `setlinkstate1 on` → DHCP cấp **`192.168.1.242`** (MAC `08-00-27-49-0b-fc`). Sau link flap, `Get-NetNeighbor` thấy đúng MAC VirtualBox.
- Ghi `/etc/rancher/k3s/config.yaml` chỉ còn `tls-san: [198.18.0.22]`, bỏ `node-ip` cứng để K3s tự chọn IP theo default route; restart `k3s`. Kết quả: `k3s-node-3 Ready`, `INTERNAL-IP 192.168.1.242`, chứng chỉ API có SAN `192.168.1.242` và IPv6 toàn cục, giữ SAN cũ `192.168.4.108` + `198.18.0.22` từ unit.
- Kiểm tra từ Windows host: `https://192.168.1.242:6443/version` bắt tay TLS OK (401 khi không có credential), NodePort `30900` (MinIO), `30901`, `30818` (Iceberg REST), `30880` (Trino), `31808` (Spark History) đều mở; `30888` (Superset) chưa deploy. Toàn bộ pod `lake` (MinIO, Postgres, Iceberg REST, Spark History, Trino) vẫn `Running` sau restart.
- NTP đã đồng bộ (`NTPSynchronized=yes`), DNS/Internet trong VM OK.
- **Tiếp theo:** join `k3s-node-2` (`192.168.1.241`) và `k3s-node-1` vào Master `https://192.168.1.242:6443`.

### 2026-12-10 — `k3s-node-2` (Máy 2) — Đã lên LAN `Giai Tich 4`: **`192.168.1.241`**, sẵn sàng join
- Làm theo hướng dẫn ngay bên dưới. Windows của Máy 2 bắt `Giai Tich 4` (`192.168.1.240/24`), Docker Desktop không chạy.
- VM đang tắt sẵn → `VBoxManage modifyvm k3s-node-2 --natpf1 delete ssh` rồi `--nic1 bridged --bridgeadapter1 "Killer(R) Wi-Fi 6 AX1650i 160MHz Wireless Network Adapter (201NGW)" --cableconnected1 on` → `startvm --type headless`. Cấu hình giữ **4 vCPU / 10 GB**.
- Tìm IP bằng Mục 5.2 (MAC `08-00-27-21-43-45`): **`192.168.1.241`** (DHCP, gateway `192.168.1.1`). `ssh bigdata@192.168.1.241` vào thẳng bằng key, không hỏi mật khẩu.
- Kiểm tra trong VM: `hostname` = `k3s-node-2`, `nproc` = 4, RAM 9.7 GiB, `systemctl is-system-running` = `running`, ping host 0.2 ms, ra Internet được (`https://get.k3s.io` → HTTP 200), `/` còn 102 GB trống, dữ liệu dev `/data/{bronze,lake}` còn nguyên. **Chưa cài K3s agent** (chờ Máy 1 join).
- Lưu ý NTP: lúc mới bật, `timesyncd` cứ thử server IPv6 của `ntp.ubuntu.com` (mạng có cấp IPv6 qua RA) nên `NTPSynchronized=no`. NTP qua IPv4 vẫn thông (lệch ~0.6 s). `sudo systemctl restart systemd-timesyncd` → `yes` sau ~5 s. Máy khác gặp tương tự thì làm như vậy trước khi join.
- IP do DHCP cấp nên có thể đổi khi VM/laptop kết nối lại → trước khi join hoặc khi mất kết nối, quét lại MAC theo Mục 5.2.
- **Chờ Máy 1:** join `k3s-node-2` vào Master `k3s-node-3` (VM đang bật headless trên Máy 2).

### 2026-12-10 — Hướng dẫn ghép mạng `Giai Tich 4` (`192.168.1.x`) cho `k3s-node-2` & `k3s-node-3`
Khi cả 3 máy đã kết nối vào Wi-Fi **`Giai Tich 4`**:
- **Trên Máy 2 (`k3s-node-2`):**
  1. Đóng **Docker Desktop** & các app nặng trên Windows (chỉ giữ 10 GB cho VM, còn 6 GB cho Windows).
  2. Nếu VM `k3s-node-2` đang chạy chế độ NAT → tắt êm (`VBoxManage controlvm k3s-node-2 acpipowerbutton`).
  3. Mở VirtualBox → **Settings → Network → Adapter 1** → đổi từ **NAT** sang **Bridged Adapter**, chọn đúng card Wi-Fi đang bắt `Giai Tich 4` *(hoặc chạy: `VBoxManage modifyvm k3s-node-2 --nic1 bridged --bridgeadapter1 "<Tên card Wi-Fi>"` và xóa rule port-forward NAT nếu có)*.
  4. Bật VM không cửa sổ cho nhẹ RAM: `VBoxManage startvm k3s-node-2 --type headless`.
  5. Lấy IP LAN mới (từ `VBoxManage guestproperty` hoặc quét ARP trên Windows bằng Mục 5.2 với dải `192.168.1.*`), kiểm tra `ssh bigdata@<IP_NODE_2>` thông và báo lại để Máy 1 điều khiển join vào Master `k3s-node-3`.
- **Trên Máy 3 (`k3s-node-3` / `DESKTOP-MHFC8K5`):**
  1. Trong VirtualBox (tên VM là `k3s-node-2`, hostname bên trong là `k3s-node-3`), đảm bảo **Adapter 1 = Bridged Adapter** trỏ đúng `Intel(R) Wi-Fi 6E AX211 160MHz` đang bắt `Giai Tich 4`.
  2. Bật VM (`VBoxManage startvm k3s-node-2 --type headless`). Do đã có sẵn SSH key `duality` & `id_ed25519`, Máy 1 sẽ tự quét MAC `08-00-27-49-0b-fc` để vào cập nhật IP mới cho K3s Master.

### 2026-12-08 — `k3s-node-3` (Thành viên A) — Dựng thành công Stack K8s (1-node test) & Trino `lake`
- Đã sửa `docker/spark/Dockerfile` (cài Python 3.11 vào `/opt/python` quyền `a+rX` qua `uv`), `k8s/10-minio-*.yaml` (dùng `alpine/minio:RELEASE.2025-10-15T17-29-55Z`), `k8s/15-minio-init-buckets.yaml` (dùng `boto3` trong `openalex-spark:3.5.6`), và `k8s/40-trino.yaml` (`query.max-memory-per-node=1GB`).
- Build & import xong `openalex-spark:3.5.6` vào K3s `containerd`.
- **Trạng thái trên `k3s-node-3` (`192.168.4.108`):** toàn bộ 5/5 pod (`minio-0`, `postgres`, `iceberg-rest`, `spark-history`, `trino-coordinator`) đều **`1/1 Running`**, `minio-init-buckets` **`Complete`** (3 bucket: `bronze`, `warehouse`, `spark-logs`), Trino `SHOW CATALOGS` đã thấy **`lake`**.
- **Bước tiếp theo:** tải dữ liệu `micro` vào MinIO và chạy thử `jobs/{silver,gold}.py` trên K3s, hoặc ghép `k3s-node-1` & `k3s-node-2` vào cụm.

### 2026-12-08 — `k3s-node-2` (Máy 2) — Hạ về `4 vCPU` (RAM giữ 10 GB)
- Theo đề nghị của Máy 1 (nhật ký 2026-12-08 bên dưới): `VBoxManage modifyvm k3s-node-2 --cpus 4` (lúc VM đang tắt). Giờ cả 3 node đều **4 vCPU**.
- Đã boot lại và kiểm tra: `nproc` = 4, RAM 9.7 GiB, `systemctl is-system-running` = `running`, swap tắt, Docker `29.10.1` thấy `ncpu=4`. Dữ liệu dev (`/data/bronze`, `/data/lake/warehouse`) còn nguyên.
- Lưu ý: trước đó VM ở trạng thái `aborted` (bị dừng đột ngột khi tắt laptop lúc VM còn chạy). Boot lại vẫn bình thường. Lần sau nên tắt VM bằng ACPI trước khi tắt máy (Mục 5.1).
- NIC1 **vẫn là NAT** + SSH `127.0.0.1:2222` (Máy 2 chưa ở LAN chung). Snapshot `clean-node-ready` vẫn lưu 10 vCPU: nếu restore thì chạy lại `--cpus 4`.

### 2026-12-08 — Máy 1 (Thành viên A) — Downloader Bronze, Spark Image & Bộ Manifest `k8s/`
- **Đã làm:**
  - `src/openalex_lake/downloader.py` + `openalex-download` CLI (`pyproject.toml` extra `[download]`): đọc `manifests/manifest_<tier>.json` + `manifest_dimensions.json`, tải song song 8 luồng từ OpenAlex S3 lên MinIO (`s3a://bronze/openalex/2026-10-14/...`), kiểm tra `content_length`, tự động project `authors` Parquet chỉ lấy 9 cột (~4.23 GB thay vì 74 GB).
  - `docker/spark/Dockerfile` + `docker/spark/spark-defaults.conf`: image `openalex-spark:3.5.6` đóng gói sẵn 4 JAR (`iceberg-spark-runtime-3.5_2.12:1.9.2`, `iceberg-aws-bundle:1.9.2`, `hadoop-aws:3.3.4`, `aws-java-sdk-bundle:1.12.262`), cài sẵn `openalex-lake`, catalog REST tên **`lake`**, eventLog về `s3a://spark-logs/events`, executor đồng nhất `3 cores / 4g heap + 1g overhead`.
  - Bộ `k8s/` (`k8s/README.md`): Namespace/RBAC (`00`), MinIO 1-node (`10-minio-1node.yaml`) & 3-node (`10-minio-3node.yaml`), bucket init (`15`), Postgres + Iceberg REST `lake` (`20`), Spark History Server (`30`), Trino catalog **`lake`** (`40`), Superset (`50`), cùng helper `scripts/spark-submit-k8s.sh`.
  - Test: `uv run --extra download pytest -m "not spark" -q` → **19 passed** (gồm `tests/test_downloader.py`), `openalex-download --tier micro --dry-run` OK.
- **Chưa làm (bước tiếp theo của A):** build image `openalex-spark:3.5.6` trên `k3s-node-3`, apply `k8s/` mode 1-node, tải `micro` vào MinIO và chạy thử `jobs/{silver,gold,bench}.py` trên K3s.

### 2026-12-08 — `k3s-node-1` (Máy 1 / Thành viên A) — Chuẩn hóa đồng nhất `4 vCPU` trên cụm
- Hạ `k3s-node-1` từ `8 vCPU` → **`4 vCPU / 16 GB RAM`** để đồng đều CPU với `k3s-node-3` (`4 vCPU`) và tránh lệch số liệu Scale-out (E2).
- Khi chạy Spark trên K3s sẽ cố định mỗi Executor pod dùng chung kích thước (`3 cores / 4g heap + 1g overhead = 5 GB`) để chạy vừa khít cả trên `k3s-node-2` (10 GB RAM).
- Nhờ Máy 2 hạ `k3s-node-2` từ `6 → 4 vCPU` trước khi join cụm K3s để cả 3 node đồng nhất 100% (`4 vCPU`).

### 2026-12-07 — `k3s-node-3` (Máy 3 / `DESKTOP-MHFC8K5`) — Cài xong K3s Server (Master) `v1.37.3+k3s1`
- Hạ `k3s-node-3` từ `6 vCPU` về **`4 vCPU / 16 GB RAM`** để tránh hẳn lỗi `soft lockup` khi chạy lâu dưới VirtualBox NEM (`HypervisorPresent=True`).
- Đã cài **K3s Server (Master)** thành công (`--node-name k3s-node-3 --write-kubeconfig-mode 644 --tls-san 192.168.4.108 --tls-san 198.18.0.22`):
  - `k3s-node-3   Ready   control-plane   v1.37.3+k3s1   192.168.4.108`
- Token join nằm tại `/var/lib/rancher/k3s/server/node-token` trên `k3s-node-3` (không commit lên Git).
- **Bước tiếp theo:** khi tập hợp `k3s-node-1` và `k3s-node-2` cùng LAN (hoặc VPN/overlay), join 2 worker vào `k3s-node-3`, rồi triển khai `k8s/` (MinIO, Iceberg REST `lake`, Spark, Trino `lake`, Superset) khớp với `docs/ETL_ANALYTICS_BENCHMARKS.md` của Thành viên B.

### 2026-12-07 — Máy 2 (Thành viên B) — Ngày 2–4 phần Data: ETL Silver/Gold, 5 nhóm phân tích, harness E1–E4
- **VM node-2:** đổi **10 → 6 vCPU** (RAM 10 GB giữ nguyên) cho đồng bộ 3 máy. Đang ở Wi-Fi trường nên NIC1 tạm là **NAT + chuyển cổng SSH** (`ssh -p 2222 bigdata@127.0.0.1`, xem Mục 4, lỗi #12). Khi gom 3 máy về LAN phải đổi lại Bridged (Ethernet).
- **Đã làm** (hướng dẫn chạy + thiết kế: [`docs/ETL_ANALYTICS_BENCHMARKS.md`](./docs/ETL_ANALYTICS_BENCHMARKS.md)):
  - `openalex-silver`: Bronze → Silver (9 bảng) + bảng kiểm tra chất lượng `lake.silver.dq_report`.
  - `openalex-gold` + `sql/gold/`: 15 bảng Gold cho 5 nhóm phân tích. `sql/analytics/trino/`: 17 truy vấn cho Superset.
  - `openalex-bench`: harness E1–E4 (đo qua Spark REST API, ghi `runs.csv` + bảng `lake.bench.runs`), `skew-profile` cho E3.
  - `jobs/{silver,gold,bench}.py`: entry point cho `spark-submit`. Test: 16 unit (Windows) + 3 Spark end-to-end (VM) đều PASS.
- **Chạy thử tier micro trong VM** (`local[6]`, catalog Hadoop local, Bronze tải về `/data/bronze`): Silver 46,098 works đạt chuẩn / 119,487 dòng Bronze, 0 bản trùng, ~105 s. Gold 15 bảng ~47 s. Benchmark E1–E4 chạy hết (`benchmarks/results-dev/micro/`, chỉ để kiểm tra harness, không dùng số liệu cho báo cáo).
- **Phát hiện từ dữ liệu thật:**
  - ~3–6% authorship trong OpenAlex có `author.id = null` (tác giả chưa định danh). ETL giữ lại vì vẫn dùng được cho thống kê cơ quan / quốc gia.
  - `authors` phải đọc **đủ 517 file** Parquet mới có coverage đúng. Đọc 3 file → 0 tác giả khớp.
  - `cited_in_subset` của micro chỉ ~0.1%, nên `citation_flow` chỉ có ý nghĩa ở tier lớn.
- **Cần A (Ngày 2–3):** Spark image có code repo + JAR Iceberg/S3; catalog REST tên `lake`; catalog Trino cũng tên **`lake`**; Bronze theo đường dẫn `s3a://bronze/openalex/2026-10-14/{jsonl,parquet}/...` (hoặc báo B đường dẫn khác để truyền `--bronze-root`). Danh sách conf: tài liệu trên, Mục 2.2.
- **Chưa làm (để Ngày 5–7):** chạy chính thức trên cluster (Small/Medium/Large), phân tích kết quả, biểu đồ, báo cáo.

### 2026-12-07 — `k3s-node-3` (Máy 3 / `DESKTOP-MHFC8K5`) — Hoàn thành Bước 1 → 4, `Ready for K3s Join`
- **Host:** Win 11 Pro, i7-12850HX (16C/24T), 32 GB RAM, `D:` trống 472 GB. Truy cập từ xa qua Cloudflare Zero Trust (`bulubulu-balabala`, `198.18.0.22`).
- **Bước 2:** cài `uv 0.13.13`, `kubectl 1.37.3`, `helm 4.3.3`, `VirtualBox 7.2.22`; đã có `git 2.56.1`. Clone repo vào `D:\Project4`.
- **Bước 3–4 (Headless CLI):** dùng `noble-server-cloudimg-amd64.ova` (563 MB) + `seed.iso` (`cidata`, user `bigdata`, SSH keys, DHCP) + `120 GB` VDI, chạy `setup-node.sh` → Docker `29.10.1`, Swap `0B`, `/` `116 GB`, `/data/minio/disk{1,2}` & `/data/spark-local` OK, UFW tắt.
- **Lưu ý sự cố đã xử lý:** do host bật WSL2 (`HypervisorPresent=True`), VM ban đầu dùng `12 vCPU` (và thử `10 vCPU`) bị deadlock dưới VirtualBox NEM; đã chuyển ổ đĩa sang `SATA (IntelAhci)`, `--paravirtprovider hyperv`, và chốt mức ổn định tối đa dưới NEM là **`6 vCPU / 20 GB RAM`** → boot nhanh và SSH ổn định (xem Mục 4, lỗi #11). Đã đổi hostname thành `k3s-node-3`. VM hiện đang **bật** tại `192.168.4.108` (nếu sau này muốn nâng lên 10–12 vCPU thì tắt Hyper-V/WSL2 trên host `DESKTOP-MHFC8K5` bằng `bcdedit /set hypervisorlaunchtype off` + reboot).

### 2026-12-06 — Máy 2 (Thành viên B) — Ngày 1 phần Data: khảo sát S3, manifest, ER + DDL
- **Đã làm** (chi tiết trong [`docs/DATA_MODEL.md`](./docs/DATA_MODEL.md)):
  - Khung project `uv` (`pyproject.toml`, `uv.lock`, `src/openalex_lake/`, `tests/`).
  - Công cụ `uv run openalex-manifest`. Đã đóng băng `manifests/manifest_{micro,small,medium,large}.json` + `manifest_dimensions.json` cho snapshot **2026-10-14**.
  - DDL Iceberg `sql/ddl/silver.sql` (9 bảng) + `sql/ddl/experiments.sql` (E1/E4). **Đã chạy thử trên Spark 3.5.6 + Iceberg 1.9.2** (trong VM node-2).
- **Tier:** micro 0.21 GB / 119K works · small 1.88 GB / 865K · medium 7.99 GB / 4.07M · large 19.99 GB / 10.17M. Mọi tier đều cần thêm dimensions 0.57 GB + authors Parquet (chỉ các cột cần) 4.23 GB.
- **Khác kế hoạch:** xem `docs/DATA_MODEL.md` Mục 5 (bố cục S3 mới, chọn phân vùng theo tỷ lệ đạt chuẩn thay vì "mới nhất", authors lấy từ Parquet + semi-join).
- **Ghi chú cho Thành viên A (Downloader, Ngày 2):**
  - Đọc `manifests/manifest_<tier>.json` + `manifests/manifest_dimensions.json`. `url` dạng `s3://openalex/...`, đổi sang `https://openalex.s3.amazonaws.com/...` nếu tải qua HTTP. Bucket công khai, không cần key (`--no-sign-request`).
  - **Tải song song:** 1 luồng chỉ ~2 MB/s, 8 range-GET song song ~7.4 MB/s (đo từ mạng nhà Máy 2).
  - Kiểm tra `content_length` từng file khớp manifest. Snapshot có thể bị thay sau **2027-01-13**, nên cần tải Bronze xong trước ngày đó.
  - `authors`: `format: parquet` + `columns` (9 cột). Chỉ đọc các cột đó (pyarrow `read_table(columns=…)` hoặc Spark đọc thẳng `s3a://openalex/...` ẩn danh), khoảng 4.23 GB thay vì 74 GB.
  - Đề xuất đường dẫn Bronze: `s3a://bronze/openalex/2026-10-14/{jsonl,parquet}/<entity>/updated_date=…/part_NNNN.*` (A chốt, ghi lại vào đây).
  - Spark image: DDL đã kiểm tra với `iceberg-spark-runtime-3.5_2.12:1.9.2`. Nếu A chọn phiên bản khác thì báo B chạy lại kiểm tra.
- **Máy 2:** VM node-2 đang **bật** (đã cài thêm `openjdk-17-jre-headless`, `uv` để chạy thử Spark local).

### 2026-12-05 — Máy 2 — Thêm luật "pull & đọc `.md` mới", sửa lịch sử 2 commit
- Thêm vào Mục 1: trước khi làm bất cứ việc gì phải pull và đọc mọi file `.md` mới/bị sửa.
- Đã đọc `docs/PROJECT_PLAN_7_DAYS.md` (Máy 1 push).
- **Force-push trên `main`:** viết lại message 2 commit của Máy 2 (bỏ dòng `Co-Authored-By`), nội dung file không đổi: `f1f749d` → `611edc5`, `c2e6fac` → `4dd90ff`. Ai đã pull 2 commit cũ thì chạy `git fetch && git reset --hard origin/main` (khi không có thay đổi chưa commit).

### 2026-12-05 — `k3s-node-2` (Máy 2) — Hoàn thành Bước 1 → 4, `Ready for K3s Join`
- **Host:** Win 11 Home, i9-12900H (14C/20T), 16 GB RAM. Hyper-V/WSL2 tắt, VirtualBox chạy native.
- **Bước 2:** cài `uv 0.13.13`, `helm 4.3.2`, `VirtualBox 7.2.22` (thêm vào User `PATH`). Có sẵn `git 2.51.2`, `kubectl 1.36.1` (bản đi kèm Docker Desktop).
- **Bước 3:** ISO `ubuntu-24.04.5-live-server-amd64.iso` đã kiểm SHA256 khớp. `create-vm.ps1 -VmName k3s-node-2 -MemoryMB 10240 -Cpus 10`, Bridged qua *Killer E2600 Gigabit Ethernet*. Cài offline (ngắt cáp ảo), không LVM, `/` = 118 GB.
- **Sau cài:** thêm netplan DHCP cho `enp0s3` (vì cài offline). Chép SSH key và bật sudo không mật khẩu (xem Mục 4, lỗi #3).
- **Bước 4:** clone repo vào VM, chạy `sudo ./scripts/setup-node.sh` → OK. Reboot 1 lần.
- **Definition of Ready:** PASS hết (hostname, IP `192.168.1.40`, Swap `0B`, `/` 118 GB, Docker `29.10.1` chạy không cần sudo, `/data/*` có đủ, `overlay` + `br_netfilter`, `ip_forward=1`, UFW tắt, NTP đã đồng bộ).
- **Kết thúc:** tắt VM bằng ACPI, chụp snapshot `clean-node-ready`. VM hiện đang **tắt**.
- **Khác so với hướng dẫn chuẩn:** thêm `/etc/sudoers.d/90-bigdata` (NOPASSWD) để agent tự động hóa được qua SSH.

### 2026-12-05 — `k3s-node-1` (Máy 1) — Khởi tạo repo & hoàn thành node 1
- Khởi tạo repo, `create-vm.ps1`, `setup-node.sh`, ép LF cho `*.sh` qua `.gitattributes`.
- Thêm mẹo cài offline tránh kẹt `vn.archive.ubuntu.com` + lệnh netplan DHCP.
- `k3s-node-1` đạt `Ready for K3s Join` (8 vCPU / 16 GB / 120 GB).
- Thêm hướng dẫn tắt VM an toàn, snapshot, checklist khi khởi động lại trên LAN chung (Mục 4.1).

---

## 4. Sự Cố Đã Gặp & Cách Khắc Phục

| # | Triệu chứng | Nguyên nhân | Cách sửa |
| :-: | :--- | :--- | :--- |
| 1 | Boot VM dừng ~2 phút ở `Job systemd-networkd-wait-online.service ... start running` | Cài offline nên Ubuntu chưa có cấu hình mạng | Không phải treo, đợi tự qua (~2 phút) rồi Enter để ra `login:`. Sau đó áp netplan DHCP (#2). |
| 2 | Quét LAN không thấy VM; `ip -br link` thấy `enp0s3 DOWN` | Cài offline → không có netplan cho card mạng | `printf "network:\n  version: 2\n  ethernets:\n    enp0s3:\n      dhcp4: true\n" \| sudo tee /etc/netplan/01-netcfg.yaml && sudo chmod 600 /etc/netplan/01-netcfg.yaml && sudo netplan apply` |
| 3 | Đã chép SSH key nhưng vẫn hỏi mật khẩu; `wc -c ~/.ssh/authorized_keys` ra **115** thay vì **111** | PowerShell (cửa sổ Admin) chèn **BOM** UTF-8 (`EF BB BF`, 3 byte) khi pipe `type key.pub \| ssh ...` | Trong VM: `sed -i 's/^\xEF\xBB\xBF//; s/\r$//' ~/.ssh/authorized_keys`. **Phòng tránh:** dùng lệnh không pipe ở Mục 5.3. |
| 4 | `ssh host "... \"chuỗi\" ..."` từ PowerShell 5.1 báo `syntax error near unexpected token` | PowerShell 5.1 xóa dấu `"` lồng bên trong khi truyền tham số cho chương trình ngoài | Bên trong chỉ dùng nháy đơn `'`, hoặc chạy từ Git Bash: `ssh host 'bash -s' <<'EOF' ... EOF` |
| 5 | `git` báo `detected dubious ownership in repository` | Ổ `D:` là hệ thống file không ghi nhận chủ sở hữu | `git config --global --add safe.directory '<đường dẫn repo, dùng dấu />'` |
| 6 | `VBoxManage modifyvm <vm> --cableconnected1 on` lỗi khi VM đang chạy | `modifyvm` chỉ dùng được khi VM tắt | Khi VM đang chạy: `VBoxManage controlvm <vm> setlinkstate1 on`. Khi VM tắt: `modifyvm` để lưu vĩnh viễn. |
| 7 | Lúc boot có dòng đỏ `vmwgfx ... *ERROR* ... unsupported hypervisor` | Driver đồ họa VMSVGA trên VirtualBox | Vô hại, bỏ qua. |
| 8 | VirtualBox chạy chậm / VM ì | Hyper-V/WSL2 (Docker Desktop) đang bật → VirtualBox chạy qua lớp Hyper-V | Kiểm tra `(Get-CimInstance Win32_ComputerSystem).HypervisorPresent` (nên là `False`). Máy 16 GB: **tắt Docker Desktop** khi chạy VM. |
| 9 | PySpark trên Windows: `The system cannot find the file C:\Users\HOANG.` khi tạo SparkSession | Script `.cmd` của Spark vỡ khi đường dẫn user có dấu cách | Chạy Spark trong VM Linux (`ssh bigdata@<VM_IP>`, có `uv` + Java 17), hoặc đặt project/cache ở đường dẫn không có dấu cách. |
| 10 | Python ghi danh sách URL rồi `curl` báo lỗi hết | Python trên Windows ghi `\r\n` → URL dính `\r` | `tr -d '\r' < file` trước khi đọc trong Git Bash. |
| 11 | VM trên host bật WSL2/Hyper-V (`HypervisorPresent=True`) bị `cpu_stopper_thread` / `soft lockup` khi boot | VirtualBox chạy chế độ NEM với quá nhiều vCPU (`12`) + controller `LsiLogic` | Chuyển disk controller sang `SATA (IntelAhci)`, giảm xuống `4 vCPU` và bật `--paravirtprovider hyperv`. |
| 12 | Mang laptop sang mạng khác (vd. Wi-Fi trường `Hust.Student`, /16, cách ly client): VM Bridged không có IP / không SSH được | Card Bridged trỏ vào Ethernet đã rút dây; bridge qua Wi-Fi trên mạng công cộng thường bị chặn | Khi **chỉ cần làm việc trên 1 máy**: đổi NIC1 sang NAT + chuyển cổng SSH: `VBoxManage controlvm <vm> nic1 nat`, `VBoxManage controlvm <vm> natpf1 "ssh,tcp,127.0.0.1,2222,,22"`, `setlinkstate1 off` rồi `on` → `ssh -p 2222 bigdata@127.0.0.1`. **Trước khi join K3s** đổi lại Bridged: tắt VM, `VBoxManage modifyvm <vm> --natpf1 delete ssh --nic1 bridged --bridgeadapter1 "<card đang nối mạng chung>"`. Wi-Fi riêng của nhóm như `Giai Tich 4` cho bridge qua card **Wi-Fi** bình thường (đã thử với `k3s-node-2`, 2026-12-10). |
| 13 | Đổi số vCPU báo lỗi khi VM đang chạy / đang "saved" | `modifyvm` cần VM tắt hẳn | Bật VM, tắt bằng ACPI (`controlvm <vm> acpipowerbutton`), rồi `modifyvm <vm> --cpus N`. Snapshot `clean-node-ready` vẫn lưu cấu hình cũ (10 vCPU): nếu restore thì chạy lại `--cpus 4`. |
| 14 | VM đang chạy vẫn giữ IP LAN cũ (`192.168.4.108`) sau khi host đổi sang Wi-Fi `Giai Tich 4`; không SSH được, ARP không thấy MAC `08-00-27-*` | DHCP chỉ chạy lại khi carrier đổi; VM boot trước khi host chuyển mạng nên lease cũ còn hiệu lực | Không cần reboot: `VBoxManage controlvm <vm> setlinkstate1 off` → đợi 4 s → `setlinkstate1 on`, đợi ~15 s rồi quét lại dải `192.168.1.*`. VM nhận IP mới (`192.168.1.242`). Nếu vẫn không lên, reboot VM bằng ACPI. |
| 15 | Node `NotReady`; SSH báo `kex_exchange_identification: Connection reset` dù ping vẫn thông; console VM đầy `ata1.00: failed command: WRITE FPDMA QUEUED`, `I/O error, dev sda`, `EXT4-fs (sda2): Remounting filesystem read-only` | File đĩa ảo nằm trên **ổ SSD gắn ngoài USB định dạng exFAT** (Máy 2: `D:` = Kingston XS1000). Ổ USB rớt kết nối 1–2 giây (Event Log `Microsoft-Windows-Partition/Diagnostic` 1006; `System` `disk` 51) → VirtualBox mất handle tới `.vdi` → mọi lệnh ghi lỗi → Linux chuyển `/` sang chỉ đọc. Log `VBox.log` cũng không ghi thêm được. | Tắt VM (`acpipowerbutton` sẽ không xong vì `/` đang `ro` → `controlvm <vm> poweroff`), bật lại headless: `/` trở về `rw`, ext4 `clean`, `k3s-agent` tự join lại. **Phòng tránh:** cắm ổ thẳng vào cổng USB trên laptop (không qua hub), không động vào dây và không cắm/rút sạc khi VM đang chạy, tắt *USB selective suspend* trong Power Options. Tốt nhất là đặt VM trên ổ trong NVMe (NTFS) hoặc đổi ổ ngoài sang NTFS. |
| 16 | Upload file >5 MB từ Windows lên MinIO NodePort `192.168.1.242:30900` bị `SlowDownWrite` / `ConnectionClosedError`, trong khi `192.168.1.244:30900` (`k3s-node-1` cùng máy) upload 20 MB trong 7.8s | Đẩy qua NodePort của node khác qua Wi-Fi + `workers=8` gây nghẽn/timeout VXLAN & tranh chấp I/O lúc `ctr import` | Khi chạy `openalex-download` từ Máy 1, trỏ `--s3-endpoint http://192.168.1.244:30900 --workers 4`. Nếu nâng cấp từ MinIO 1-node lên 3-node bị `unexpected drive ordering on pool`, xóa sạch `/data/minio/disk{1,2}/*` (kể cả `.minio.sys`) trên cả 3 node trước khi apply `10-minio-3node.yaml`. |
| 18 | Sau reboot Master vẫn `soft lockup` / `RCU stall`, node flapping, `kine` báo `keepalive ping failed`; `dmesg` ghi `tsc: Detected 242.083 MHz processor` | VirtualBox NEM (host bật Hyper-V) không đưa tần số TSC thật cho guest, kernel tự hiệu chuẩn qua PIT/HPET và ra sai đúng 10 lần, nên `CLOCK_MONOTONIC` chạy nhanh ~10x. Guest có thể báo CPU idle 47% mà vẫn trễ giây | `VBoxManage modifyvm <vm> --paravirtprovider kvm --hpet off` (VM phải tắt). Guest sẽ dùng `kvm-clock` với `tsc: Detected 2419.198 MHz processor`. Kiểm tra bằng `cut -d" " -f1 /proc/uptime` hai lần cách 20 s: phải xấp xỉ thời gian thực. Không sửa bằng `clocksource=hpet` vì HPET của VM làm treo initramfs. |
| 17 | VM Master mất mạng, ping/SSH không vào; console đầy `watchdog: BUG: soft lockup - CPU#x stuck`, `rcu ... self-detected stall`; sau reboot DHCP cấp IP khác (`.10`) nên 2 agent `NotReady` | VirtualBox chạy NEM khi host bật Hyper-V/WSL2, CPU bị treo nên network stack đứng theo (lỗi #11). DHCP không giữ địa chỉ cũ sau reboot | Tắt bằng ACPI (`controlvm <vm> acpipowerbutton`, đợi tới `poweroff`) rồi `startvm --type headless`. Chuyển Master sang **IP tĩnh** bằng netplan + `node-ip` trong `/etc/rancher/k3s/config.yaml` để agent không phụ thuộc DHCP. Nếu tái diễn khi benchmark lớn, giảm tải host hoặc tắt Hyper-V/WSL2. |
| 19 | MinIO 3-node sau khi reboot node báo `unexpected drive ordering on pool` dù không mất ổ đĩa | StatefulSet `minio` dùng `podAntiAffinity` nên pod `minio-0/1/2` bị K8s xếp lại vào node khác thứ tự gốc trong `/data/minio/disk1/.minio.sys/format.json` | Đọc `xl.this` và `xl.sets[0]` trong `format.json` trên cả 3 node để xác định node gốc (`minio-0` → `node-2`, `minio-1` → `node-3`, `minio-2` → `node-1`); scale `minio` về 0 rồi cordon/uncordon từng node và scale `1 → 2 → 3` để gán đúng node, **không mất dữ liệu**. |
| 20 | `apache/superset:4.1.1` trên K8s crash ngay lúc start với lỗi `Error: 'tcp' is not a valid port number.` | K8s tự inject env `SUPERSET_PORT=tcp://<cluster-ip>:8088` trùng tên biến cấu hình của Superset | Thêm `enableServiceLinks: false` và `SUPERSET_PORT: "8088"` trong `k8s/50-superset.yaml`. |
| 21 | Node `NotReady` sau khi Windows Update tự restart máy host; `VBoxManage showvminfo` báo `VMState="poweroff"` | VirtualBox không tự bật lại VM khi host khởi động lại. Windows Update restart ngoài *active hours*, kể cả lúc đang chạy benchmark qua đêm | `VBoxManage startvm <vm> --type headless`, đợi ~1 phút. Agent tự join lại; có thể tự restart 1 lần do router đổi prefix IPv6 (`NodeIPs changed`), không cần can thiệp. Sau boot chạy `sudo systemctl restart systemd-timesyncd`. Job Spark đang chạy mất executor trên node đó; driver tự xin executor mới. **Phòng tránh:** trong những ngày chạy benchmark, tạm dừng Windows Update (*Settings → Windows Update → Pause updates*) trên cả 3 máy host. |
| 22 | `k3s-node-2` chuyển `NotReady` (status `Unknown`, `MemoryPressure=Unknown`) đúng lúc preflight 12/12 00:51 UTC; mất ping `192.168.1.53`, SSH timeout, nhưng node-1/node-3 và MinIO vẫn OK | Ổ USB `D:` của Máy 2 lại rớt kết nối lúc **07:43 giờ VN = 00:43 UTC** (đúng lỗi #15), lần này VirtualBox **pause** VM. Không phải lỗi K3s/script | Máy 2 đã `poweroff` + bật lại headless: `/` `rw`, ext4 `clean`, IP vẫn `.53`, node `Ready` lúc 00:41 UTC; 01:02 UTC cả 3 node `Ready` + NTP `yes`, chạy lại `00_preflight.sh` được 0 FAIL rồi mới bắt đầu. Bài học: **luôn preflight lại ngay trước khi start**, và trên Máy 2 phải **cắm sạc suốt buổi** (USB selective suspend bật khi chạy pin). |
| 23 | Log submit có `spark.kubernetes.driver.nodeSelector.kubernetes.io/hostname=k3s-node-3` nhưng pod driver luôn chạy trên `k3s-node-1` | Spark 3.5 không nhận conf `spark.kubernetes.driver.nodeSelector.*` (chỉ `driver.nodeSelector` dạng `key=value,key=value` mới có tác dụng); lỗi có từ các app `large` ngày 10–11/12, không phải mới | Không ảnh hưởng so sánh vì driver đặt cùng chỗ ở mọi run; khi viết báo cáo ghi đúng "driver trên `k3s-node-1`", hoặc sửa thành `--conf spark.kubernetes.driver.nodeSelector.kubernetes\.io/hostname=k3s-node-3` nếu cần ghim thật. |
| 24 | Dựng dashboard Superset 4.1.1 qua REST: `POST /api/v1/dataset` treo/không có `id`; sau đó `400 CSRF token is missing`; `PUT dataset` báo `database: Unknown field`; dashboard tạo xong nhưng `GET /dashboard/{id}/charts` trả **0** | Bốn hành vi khác REST docs cũ: (a) collection **bắt buộc `/` cuối**, thiếu thì trả 308 → client nhận trang HTML; (b) JWT **vẫn cần** `X-CSRFToken` lấy từ `GET /api/v1/security/csrf_token/`; (c) PUT dataset không nhận `database`/`schema` (immutable); (d) `position_json` **không** tạo quan hệ `dashboard_slices` | `scripts/analytics/superset_dashboard.py` đã xử lý cả 4: dùng `/api/v1/dataset/`, thêm cookie jar + `X-CSRFToken` cho POST/PUT, lọc `database`/`schema` khi PUT, và gắn chart bằng SQLAlchemy trong pod (`kubectl -n lake exec deploy/superset -- python -c "… d.slices = charts …"`). Dashboard hiện 10/10 chart. |

---

## 5. Lệnh Hay Dùng

### 5.1. Bật / tắt / snapshot VM (PowerShell trên Windows)
```powershell
VBoxManage startvm k3s-node-2 --type headless          # Bật không mở cửa sổ
VBoxManage controlvm k3s-node-2 acpipowerbutton        # Tắt an toàn (ACPI)
VBoxManage snapshot k3s-node-2 list                    # Xem snapshot
VBoxManage snapshot k3s-node-2 restore clean-node-ready  # Khôi phục (VM phải đang tắt)
```

### 5.2. Tìm IP của VM trên LAN theo MAC (khi chưa vào được console)
```powershell
# Đổi 192.168.1 thành dải mạng hiện tại của máy Windows
$jobs = 1..254 | ForEach-Object { (New-Object System.Net.NetworkInformation.Ping).SendPingAsync("192.168.1.$_", 500) }
[Threading.Tasks.Task]::WaitAll($jobs) 2>$null
Get-NetNeighbor -AddressFamily IPv4 | Where-Object { $_.LinkLayerAddress -like '08-00-27*' } | Select-Object IPAddress, LinkLayerAddress
```
*(`08-00-27` là tiền tố MAC của VirtualBox.)*

### 5.3. Chép SSH key từ Windows vào VM (không bị lỗi BOM)
Chạy trong PowerShell, nhập mật khẩu VM 1 lần:
```powershell
ssh bigdata@<VM_IP> "mkdir -p ~/.ssh && chmod 700 ~/.ssh && echo '$(Get-Content $env:USERPROFILE\.ssh\id_ed25519.pub)' >> ~/.ssh/authorized_keys && chmod 600 ~/.ssh/authorized_keys"
```
*(Chưa có key thì tạo trước: `ssh-keygen -t ed25519`.)*

### 5.4. (Tùy chọn) Cho phép sudo không mật khẩu để agent tự động hóa
```powershell
ssh -t bigdata@<VM_IP> "echo 'bigdata ALL=(ALL) NOPASSWD:ALL' | sudo tee /etc/sudoers.d/90-bigdata && sudo chmod 440 /etc/sudoers.d/90-bigdata"
```

### 5.5. Chạy lại checklist Definition of Ready từ xa (Git Bash)
```bash
ssh bigdata@<VM_IP> 'bash -s' <<'EOF'
hostname; ip -4 addr show | grep inet; free -h; df -h /
docker --version; ls -ld /data/minio/disk1 /data/minio/disk2 /data/spark-local
lsmod | grep -E "^(overlay|br_netfilter)" | cut -d" " -f1; sysctl -n net.ipv4.ip_forward
sudo ufw status; timedatectl show -p NTPSynchronized
EOF
```

---

## 6. Việc Tiếp Theo

- [x] `k3s-node-3`: làm Bước 1 → 4 theo `NODE_SETUP_AND_SYNC.md`, ghi nhật ký vào Mục 3, điền Mục 2.
- [x] Máy 1 bổ sung thông tin truy cập `k3s-node-1` vào Mục 2.
- [ ] Tập hợp 3 máy trên cùng LAN (ưu tiên dây Ethernet) → cập nhật IP mới ở Mục 2. *(Wi-Fi `Giai Tich 4` ngày 2026-12-10: `k3s-node-2` = `192.168.1.241`, `k3s-node-3` = `192.168.1.242`; còn `k3s-node-1`.)*
- [x] Chọn Master & cài K3s Server: **đã cài xong `k3s-node-3` (`v1.37.3+k3s1`, `control-plane Ready`, `4 vCPU / 16 GB RAM`)**. `k3s-node-2` đã hạ về `4 vCPU` (2026-12-08). Khi tập hợp LAN, join `k3s-node-1` (`4 vCPU / 10 GB`) & `k3s-node-2` (`4 vCPU / 10 GB`) vào Master → `kubectl get nodes` đủ 3 node `Ready`.
- [x] Sau khi có cluster: tạo thư mục `k8s/` (MinIO, Iceberg REST, Spark, Trino, Superset) theo README.
- [x] (B) Ngày 1: khảo sát S3, 4 manifest + dimensions, ER + DDL Iceberg, khung project `uv`.
- [x] (A) Ngày 2: Viết Downloader `openalex-download` + `docker/spark/Dockerfile` + bộ `k8s/`.
- [x] (B) Ngày 2: PySpark ETL Bronze → Silver theo `docs/DATA_MODEL.md` Mục 4.3 + kiểm tra chất lượng (Mục 4.4), chạy thử trên micro.
- [x] (B) Ngày 3–4: Gold + 5 nhóm truy vấn phân tích (Spark SQL + Trino), harness benchmark E1–E4 + `skew-profile` (chạy thử micro trong 1 VM).
- [ ] (A) Build `openalex-spark:3.5.6`, dựng `k8s/` trên `k3s-node-3`, tải `micro` vào MinIO và chạy thử `jobs/{silver,gold,bench}.py` trên K3s.
- [ ] (B) Ngày 5–6: chạy chính thức E1–E4 trên cluster (Small/Medium/Large), hỗ trợ A chạy E5. Ngày 7: phân tích + báo cáo.
- [x] (Máy 2) Khi gom về LAN: tắt VM node-2, đổi NIC1 từ NAT về Bridged, kiểm tra IP ở Mục 2. *(2026-12-10: Bridged qua Wi-Fi `Giai Tich 4`, IP `192.168.1.241`.)*
- [x] (Máy 1) Join `k3s-node-2` (`192.168.1.241`) và `k3s-node-1` (`192.168.1.244`) vào Master `k3s-node-3` (`https://192.168.1.242:6443`) → `kubectl get nodes` đủ 3 node `Ready`. *(2026-12-10: cả 3 node `Ready`; Master dùng IP tĩnh `.242`.)*
- [x] (Máy 2) Gói Scale rerun + bổ sung tier `micro`: E2 data scale 4 tier, scale-out 1→2→3, E5b kill giữa shuffle, E4 C1/C2, E1a — `check_summary.txt` **0 cảnh báo**. *(2026-12-12, `benchmarks/results/scale/`.)*
- [x] (Máy 2) Dashboard Superset 2 KPI + 8 chart nối Trino `lake`, tái lập bằng `scripts/analytics/superset_dashboard.py`. *(2026-12-12, `docs/SUPERSET_DASHBOARD.md`.)*
- [x] Chụp ảnh DAG/SQL cho `E1b.smj`/`E1b.spj` và `E3.aqe`/`E3.baseline` (Spark History app `large` `spark-a03ccd24…`): `screenshots/12–15_*.jpg`, đủ bộ ảnh Mục 7 của plan.
- [ ] Viết báo cáo theo `docs/REPORT_WRITING_GUIDE.md` (dùng số liệu `benchmarks/results/scale/` + `benchmarks/results/large/`).
