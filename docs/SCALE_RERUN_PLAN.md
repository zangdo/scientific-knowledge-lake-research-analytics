# Kế Hoạch Chạy Bổ Sung Scale (E2) + E5b — Ngày 12/12/2026

> **Máy điều khiển:** Máy 2 (Thành viên B, host của `k3s-node-2`). Máy 1 và Máy 3 chỉ cần **bật VM** và để yên.
> **Script:** `scripts/scale/` (chạy được một lệnh `run_all.sh`, chạy lại tiếp được từ chỗ dừng).
> **Không chạy lại** E1, E3, E4, E5 cũ: 141 run trong `lake.bench.runs`, Silver/Gold `large`, layout `lake.exp.*` vẫn nằm nguyên trên MinIO 3 node.

## 0. Chọn Gói Chạy (mặc định: RÚT GỌN)

| Gói | Lệnh | Nội dung | Thời gian chạy (chưa tính ~30' bật cụm) |
| :--- | :--- | :--- | :---: |
| **Rút gọn** (mặc định) | `./scripts/scale/run_all.sh` | Tier small, medium (+ large); 1 warmup + 2 lần đo; scale-out 1/2/3 executor chỉ với `inst_collab` + `cite_flow` | **~2.5 h** |
| Đầy đủ | `PROFILE=full ./scripts/scale/run_all.sh` | Thêm micro; 1 warmup + 3 lần đo + verify; scale-out đủ 3 workload | ~5.5 h |
| + tùy chọn | `EXTRA="e5b e4-c1c2 e1a-more" ./scripts/scale/run_all.sh` | `e5b` (~10'): kill giữa shuffle. `e4-c1c2` (~20'): chạy lại E4 layout C1/C2 với 3 executor. `e1a-more` (~12'): E1a thêm 5 lần đo | +10' / +20' / +12' |

Rút gọn vẫn đúng phương pháp: có warmup, mỗi điểm đo 2 lần, có 3 executor đo lại trong cùng buổi và có drift check. Nó chỉ bớt số lần lặp, và bỏ `join5` ở phần scale-out (`join5` chiếm 188/382 s của 1 vòng).

---

## 1. Vì Sao Phải Chạy Thêm & Chạy Gì

| Hạng mục | Hiện trạng (`benchmarks/results/large/bench_runs.csv`) | Đề bài / kế hoạch yêu cầu | Việc ngày mai |
| :--- | :--- | :--- | :--- |
| **E2a — Data scale** | Chỉ có tier `large` | Đề bài Project 4: *"Scale: repeat a representative join/aggregation on increasingly large subsets"* (**bắt buộc**) | E2 trên `micro → small → medium → large`, cùng 3 executor, cùng buổi |
| **E2b — Scale-out** | Chỉ có 3 executor (và E5 vô tình chạy 2 executor) | README + `PROJECT_PLAN_7_DAYS.md` §5.2: *1 → 2 → 3 worker* | E2 trên `large` với **1, 2, 3 executor**, mỗi node tối đa 1 executor |
| **E5b — Fault tolerance** | E5 cũ: kill lúc `exec-2` đang **rảnh**, `stage_retries = 0`, `failed_tasks = 0` → không có FetchFailed / tính lại theo lineage | Kế hoạch §5.2: *FetchFailedException & stage retry* | Kill executor **giữa lúc stage reduce đang đọc shuffle** của `cite_flow` |
| Ảnh Spark UI / Superset | Chưa có | Deliverables: *Spark DAG/execution-plan evidence*, *dashboard* | Chụp khi cụm còn bật (Mục 7) |

### 1.1. Vì sao phải đo lại cả 3 executor trong cùng buổi (không dùng lại số ngày 10/12)
Số liệu cũ cho thấy môi trường (Wi-Fi chung, host Windows) dao động mạnh giữa các phiên:
- E5 ngày 11/12 chạy **2 executor** mà `cite_flow` chỉ mất **114.9 s**. Bản E2 baseline ngày 10/12 chạy **3 executor** lại mất **158.6 s**. Tổng thời gian task (`executor_run_s`) cũng chênh gấp đôi: 390 s so với 783 s, dù cùng dữ liệu và cùng plan.
- So T(1) hôm nay với T(3) hôm trước thì speedup sẽ vô nghĩa. Vì vậy `e2-large-x3` chạy lại đầu buổi, đồng thời làm điểm `large` của data scale. Bước `drift-large-x3` cuối buổi đo lại để biết môi trường trôi bao nhiêu.

### 1.2. Thiết kế đo (để báo cáo giải thích được "tại sao")
- **Cố định:** image `openalex-spark:3.5.6`, cấu hình executor y hệt `scripts/spark-submit-k8s.sh` (2 core, 4g + 1536m), driver ghim `k3s-node-3`, AQE mặc định, Trino và Superset **tắt** trong lúc Spark chạy (giống ngày 10/12), `--warmup 1 --repeat 3`.
- **Scale-out đúng nghĩa node:** pod template `scripts/scale/executor-spread.yaml` (podAntiAffinity) buộc mỗi node chỉ chạy tối đa 1 executor. Vì vậy 1, 2, 3 executor tương ứng 1, 2, 3 node. Script **hủy app** nếu sau 4 phút chưa đủ số executor Running, tránh mất cả giờ chạy sai cấu hình.
- **Chỉ số cho báo cáo** (do `50_check.py` tính sẵn):
  - Data scale: median `wall_s`, throughput (rows/s), số mũ scaling *b* trong `wall ∝ rows^b`, shuffle, và cột `joins` (plan có đổi từ SMJ sang BHJ khi bảng nhỏ không?).
  - Scale-out: speedup S(n) = T(1)/T(n), efficiency E(n) = S(n)/n, tổng thời gian task, shuffle không đổi, checksum giống hệt bản 10/12.
- **Giả thuyết cần kiểm** (ghi trước để báo cáo không "kể chuyện sau"):
  - H1: ở tier nhỏ (`micro`, `small`), thời gian bị chi phí cố định chi phối (khởi động stage, lập kế hoạch Iceberg, lập lịch task), nên *b* < 1. Ở `medium → large`, *b* tiến gần 1.
  - H2: `cite_flow` (shuffle ~1.46 GiB) có efficiency thấp nhất khi tăng node, vì shuffle phải đi qua Wi-Fi dùng chung. `inst_collab` thì quá ngắn nên bị overhead chi phối.
  - H3: E5b có `stage_retries ≥ 1` và `failed_tasks ≥ 1`, checksum vẫn khớp `17114437304017244094`.

### 1.3. Mẹo dựng tier nhỏ cho nhanh (đã kiểm chứng tính đúng)
- Bronze `large` đã chứa sẵn toàn bộ file của `micro/small/medium`, vì manifest lồng nhau (đã kiểm: `micro ⊆ small ⊆ medium ⊆ large`). Do đó **không cần tải thêm dữ liệu**.
- Spark ETL chỉ dựng 4 bảng fact mà E2 dùng (`works`, `work_authorships`, `work_institutions`, `work_citations`), mỗi tier ghi vào namespace riêng `lake.silver_<tier>`.
- Trino chép 3 bảng dimension (giống hệt nhau ở mọi tier). Bảng `authors` lấy bằng `silver.authors` SEMI-JOIN `author_id` của tier. Cách này **cho kết quả giống hệt** ETL, vì `large` có `duplicate_versions = 0`. Script tự kiểm lại giả định: số works của tier không có trong `large` phải bằng 0.
- Lý do: lần `large` mất **3,303 s chỉ để dựng `authors`** (đọc 517 file Parquet). Cách này tiết kiệm khoảng 45 phút. Nếu Trino INSERT lỗi thì chạy `AUTHORS_MODE=etl FORCE=1 ./scripts/scale/10_build_tiers.sh` (chậm hơn nhưng đúng 100% đường ETL gốc).
- **Lưu ý khi ghi báo cáo:** `silver_<tier>.authors` do Trino ghi nên số file khác bản Spark ghi (`large`: 100 file). Ghi rõ điểm này trong báo cáo, vì nó ảnh hưởng nhẹ tới phần scan `authors` của `join5`.

---

## 2. Tối Nay (11/12) — Chuẩn Bị

**Máy 2 (bạn):**
1. Commit + push thư mục `scripts/scale/` và file này, để VM Master `git pull` được:
   ```powershell
   cd "D:\Tài liệu học\2026.1\BigData\Project\scientific-knowledge-lake-research-analytics"
   git add scripts/scale docs/SCALE_RERUN_PLAN.md
   git commit -m "feat: scale re-run scripts (E2 data scale, scale-out, E5b) + plan"
   git push
   ```
2. Nhắn Máy 1 và Máy 3 làm phần "cả 3 máy" bên dưới.

**Cả 3 máy host (mỗi người tự làm trên máy mình):**
- *Settings → Windows Update → Pause updates* (1 tuần). Lỗi #21: Windows Update tự restart lúc 07:18 ngày 11/12 làm mất node-2 giữa E4.
- *Power*: khi cắm sạc thì **Never sleep / Never turn off disk**, cắm sạc suốt buổi.
- Tắt Docker Desktop (Hyper-V làm VirtualBox chậm, lỗi #8, #11).
- **Riêng Máy 2:** cắm SSD ngoài (ổ D: chứa VM) **thẳng vào cổng USB của laptop**, không qua hub. Tắt *USB selective suspend*. Không rút/cắm sạc lúc VM đang chạy (lỗi #15).

---

## 3. Lịch Chạy Gói Đầy Đủ (ước lượng từ số đo ngày 10/12; gói rút gọn xem Mục 0)

| Giờ (gợi ý) | Bước | Ưu tiên | Thời gian | Cơ sở ước lượng |
| :--- | :--- | :---: | :---: | :--- |
| 08:30 | Bật 3 VM, ghép mạng `Giai Tich 4`, kiểm IP | — | 20–30' | |
| 09:00 | `preflight` (+ `01_fix_minio_order.sh` nếu báo sai) | P0 | 5–10' | |
| 09:10 | `smoke` — 1 lần `inst_collab`, không ghi kết quả | P0 | 4' | kiểm submit, pod template, 3 executor/3 node |
| 09:15 | `build-tiers` (micro, small, medium) | P0 | ~60' | parse Bronze 215 s/GB `.gz` (large: 4,306 s / 19.99 GB) |
| 10:15 | `e2-large-x3` (verify) | P0 | ~38' | batch E2 ngày 10/12: 35.5' |
| 10:55 | `e2-medium-x3`, `e2-small-x3`, `e2-micro-x3` | P0 | ~25' | |
| 11:20 | `e5b` (kill giữa shuffle) | P2 | ~10' | 1 lần `cite_flow` + verify |
| 11:30 | `e2-large-x2` (verify) | P1 | ~50' | ≈ 1.5 × x3 |
| 12:20 | `e2-large-x1` (verify) | P1 | ~90–110' | ≈ 2.5–3 × x3. Thiếu giờ: `REPEAT_X1=2` (~70') |
| 14:10 | `drift-large-x3` | P0 | ~9' | |
| 14:20 | `export` + `50_check.py` | P0 | 5' | |
| 14:30 | Chụp ảnh UI + dựng dashboard Superset (Mục 7) | P0 | 45–60' | |

- **Tổng khoảng 6–7 giờ**, trong đó khoảng 5 giờ chạy tự động. Có thể để máy chạy và chỉ quay lại kiểm tra vài lần.
- **Nếu bị cắt thời gian:** giữ P0 (data scale + drift + export + ảnh). P1 làm `e2-large-x2` trước rồi mới tới `x1`. `e5b` chỉ tốn 10 phút nên vẫn nên giữ.

---

## 4. Từng Bước Chi Tiết

### 4.1. Bật cụm (mỗi host tự bật VM của mình; bật Master trước)
```powershell
# Máy 3 (Master, tên VM trong VirtualBox là "k3s-node-2", hostname bên trong là k3s-node-3)
VBoxManage startvm k3s-node-2 --type headless
# Đợi ~1 phút rồi:
# Máy 1:
VBoxManage startvm k3s-node-1 --type headless
# Máy 2 (bạn):
VBoxManage startvm k3s-node-2 --type headless
```
Sau khi lên (lỗi #21: NTP có thể chưa đồng bộ), trên **mỗi VM** chạy:
```bash
sudo systemctl restart systemd-timesyncd; timedatectl show -p NTPSynchronized   # phải "yes"
```
IP mong đợi: `k3s-node-1` `.244`, `k3s-node-2` `.241`, `k3s-node-3` `.242` (tĩnh). Nếu IP khác, quét theo MAC (sync.md Mục 5.2) và ghi lại vào sync.md.

### 4.2. Điều khiển từ máy bạn, nhưng chạy script **trong tmux trên VM Master**
Lý do: VM Master có sẵn `kubectl` và kubeconfig. Bash ở đó là Linux thật, nên không dính lỗi Git Bash tự đổi `/opt/...` thành `C:/Program Files/Git/...`. Quan trọng nhất, **mất SSH hay laptop ngủ thì tiến trình vẫn chạy tiếp**.
```powershell
ssh bigdata@192.168.1.242          # mật khẩu: bigdata (cloud-init)
```
```bash
tmux new -s scale                  # lần sau vào lại: tmux attach -t scale
cd ~/scientific-knowledge-lake-research-analytics
git pull
chmod +x scripts/scale/*.sh scripts/scale/*.py
./scripts/scale/00_preflight.sh    # đọc kỹ các dòng [FAIL]
```
- Nếu VM không `git pull` được, chép từ Windows sang (PowerShell, đứng ở thư mục repo): `scp -r scripts/scale bigdata@192.168.1.242:~/scientific-knowledge-lake-research-analytics/scripts/`.
- **Dự phòng** (không SSH được vào Master): chạy y hệt bằng Git Bash trên Windows. Trước đó cần lấy kubeconfig: `ssh bigdata@192.168.1.242 "cat /etc/rancher/k3s/k3s.yaml"` → đổi `127.0.0.1` thành `192.168.1.242` → lưu vào `%USERPROFILE%\.kube\config`. Các script đã đặt sẵn `MSYS_NO_PATHCONV=1`.

### 4.3. Sửa thứ tự MinIO (chỉ khi preflight báo `[FAIL] minio-N trên ...`)
```bash
./scripts/scale/01_fix_minio_order.sh     # cordon → scale 1 → 2 → 3, KHÔNG xóa dữ liệu
./scripts/scale/00_preflight.sh           # chạy lại, phải 0 FAIL
```
Thứ tự đúng (theo `format.json`, lỗi #19): `minio-0 → k3s-node-2`, `minio-1 → k3s-node-3`, `minio-2 → k3s-node-1`.

### 4.4. Chạy toàn bộ
```bash
mkdir -p benchmarks/results/scale/logs
./scripts/scale/run_all.sh 2>&1 | tee -a benchmarks/results/scale/logs/run_all.out            # gói rút gọn
# hoặc: PROFILE=full EXTRA="e5b e4-c1c2 e1a-more" ./scripts/scale/run_all.sh 2>&1 | tee -a ...
# Thoát tmux mà không dừng tiến trình: Ctrl+B rồi D
```
Mỗi bước xong được ghi dấu ở `benchmarks/results/scale/logs/done/`. Gọi lại `run_all.sh` thì script **tự bỏ qua** các bước đã xong.
Chỉ chạy vài bước: `./scripts/scale/run_all.sh e2-large-x2 e2-large-x1`. Làm lại một bước: `FORCE=1 ./scripts/scale/run_all.sh e5b`.

### 4.5. Theo dõi
```bash
tail -f benchmarks/results/scale/logs/session.log                        # tiến độ, dòng "r0 ok wall=..."
kubectl -n lake get pods -o wide -l spark-role                           # driver/executor nằm node nào
cat benchmarks/results/scale/logs/<tag>.executors.csv                   # số executor Running theo thời gian
```
Xem app đang chạy trên trình duyệt Windows: Spark History `http://192.168.1.242:31808` → *Show incomplete applications*.

---

## 5. Kết Quả Sinh Ra (trong `benchmarks/results/scale/`)

| File | Nội dung |
| :--- | :--- |
| `bench_runs_scale.csv` | Các run mới (`label` = `scale:exec=1/2/3`, `scale:exec=3:drift`, `E5b_midshuffle`), đủ cột như `bench_runs.csv` cũ kèm `plan_final` |
| `bench_runs_all.csv` | Toàn bộ `lake.bench.runs` (141 run cũ + run mới) |
| `tier_sizes.tsv` | Số dòng / số file / byte từng bảng Silver theo tier (trục x của data scale) |
| `etl_run_report_<tier>.tsv` | Thời gian ETL từng tier (stage parse Bronze, ghi từng bảng) → thêm 1 đường cong scaling của ETL |
| `check_summary.txt` | Bảng A–D + cảnh báo do `50_check.py` in ra |
| `logs/<tag>.driver.log`, `.executors.csv`, `.placement.txt`, `.command.txt` | Bằng chứng từng app: lệnh submit, executor nằm node nào, timeline |
| `logs/<tag>.kill.json` | Timeline E5b: thời điểm kill, stage/tiến độ lúc kill, lúc driver đánh dấu mất executor, executor thay thế, stage retry |
| `evidence_*.txt` | `kubectl get nodes/pods -o wide` lúc xuất |

Sau khi xong, **chép về Windows** rồi push:
```powershell
scp -r bigdata@192.168.1.242:~/scientific-knowledge-lake-research-analytics/benchmarks/results/scale ".\benchmarks\results\"
git add benchmarks/results/scale; git commit -m "docs: scale re-run results (E2 data scale, scale-out, E5b)"; git push
```
(`bench_runs_all.csv` khoảng vài MB, vẫn dưới giới hạn GitHub.)

---

## 6. Tiêu Chí Nghiệm Thu (đọc `check_summary.txt`)

- [ ] Mục **CẢNH BÁO** không có dòng nào `SAI SỐ EXECUTOR` (mỗi run ghi nhận đúng 1/2/3 executor).
- [ ] Bảng B: cột `checksum_ok = yes` cho cả 1/2/3 executor. Tức là checksum khớp bản ngày 10/12, chứng minh kết quả không phụ thuộc mức song song và không phụ thuộc ngày chạy.
- [ ] Bảng C: lệch drift ≤ 10%. Nếu lệch hơn, vẫn dùng số liệu nhưng báo cáo phải ghi rõ nhiễu môi trường.
- [ ] Bảng D: `stage_retries ≥ 1`, `checksum_khớp = True`. Nếu `stage_retries = 0`: `FORCE=1 KILL_FRAC=0.5 ./scripts/scale/30_e5_midshuffle.sh`.
- [ ] `tier_sizes.tsv` đủ 4 tier. Dòng `[check-<tier>] works không có trong large = 0`.

---

## 7. Ảnh Cần Chụp (sau bước `export`, lúc Trino + Superset đã bật lại)

| # | Ở đâu | Chụp gì | Dùng cho |
| :-: | :--- | :--- | :--- |
| 1 | Spark History `:31808` → app `openalex-bench-large` (10/12, ~184 phút) → **SQL** → query `E1b.citations_x_works.smj` và `.spj` | DAG: `smj` có 2 `Exchange hashpartitioning` trước `SortMergeJoin`, `spj` không có | Chương 5 (E1b) |
| 2 | cùng app → SQL → `E3.inst_pairs.aqe` | Node `AQEShuffleRead` ghi **coalesced** (không phải *skewed*), số partition 200 → ~7 | Chương 6 (E3, AQE không tách skew) |
| 3 | cùng app → **Stages** → stage nặng nhất của `E3.inst_pairs.baseline` | *Summary Metrics* (min / median / max duration) + *Event Timeline* | Chương 6 (phân phối task) |
| 4 | Spark History → app E5b (hôm nay) → **Executors** + **Jobs → Event Timeline** | executor bị *Removed*, executor mới *Added*, stage có attempt 1 | Chương 6 (E5b) |
| 5 | Spark History → 3 app `scale:exec=1/2/3` → **Executors** | số executor và địa chỉ `10.42.0.x / 10.42.1.x / 10.42.2.x` | Chương 6 (scale-out) |
| 6 | MinIO Console `:30901` (`minioadmin` / `minioadmin123`) | 3 bucket + dung lượng, trang *Monitoring → Metrics/Drives* (6 drive) | Chương 2 |
| 7 | Trino UI `:30880` | *Cluster Overview* có 2 active worker + 1 query đang chạy (ví dụ q5e) | Chương 7 |
| 8 | Superset `:30888` (`admin` / `admin`) | Dashboard 6–8 chart dựng từ `sql/analytics/trino/*.sql`: q1a, q1b, q2b, q2c, q3b, q4a, q5a, q5c | Chương 7 (dashboard 5%) |
| 9 | `kubectl get nodes -o wide` và `kubectl -n lake get pods -o wide` | 3 node `Ready` + vị trí các pod | Chương 2 |

Cách dựng dashboard nhanh: *SQL Lab → chọn database `Trino Lake` → dán từng khối `-- name:` → Run → Save dataset → Create chart* theo gợi ý ở dòng `-- chart:` trong file SQL → thêm vào 1 dashboard *OpenAlex Knowledge Lake*.

---

## 8. Xử Lý Sự Cố Hay Gặp

| Triệu chứng | Nguyên nhân thường gặp | Xử lý |
| :--- | :--- | :--- |
| `smoke`/bước nào đó báo `chỉ có 2/3 executor Running ... đã hủy app` | 1 node `NotReady` / thiếu RAM / Trino-Superset chưa tắt hẳn | `kubectl get nodes`, `kubectl -n lake describe pod <exec-pending>`. Sửa xong chạy lại đúng bước đó |
| Node `NotReady` giữa chừng | host ngủ / Windows Update / USB rớt (lỗi #15, #21) | Bật lại VM headless, đợi `Ready`, `FORCE=1` chạy lại **đúng bước bị hỏng** (các bước khác giữ nguyên) |
| MinIO `unexpected drive ordering` | pod bị xếp sai node sau reboot (lỗi #19) | `01_fix_minio_order.sh` |
| `[dims-<tier>] Trino ... lỗi` | Trino thiếu RAM / chưa sẵn sàng | Chạy lại `10_build_tiers.sh` (bước ETL đã xong sẽ bỏ qua). Vẫn lỗi thì `AUTHORS_MODE=etl FORCE=1` |
| `smoke` lỗi ngay lúc submit (log `submit-*.log` nhắc `podTemplateFile` / ConfigMap) | Pod template chưa mount được | `SPREAD_EXECUTORS=0 ./scripts/scale/run_all.sh`. Khi đó vị trí executor không được ép nhưng vẫn ghi lại trong `*.placement.txt`, nên báo cáo phải nêu rõ |
| E5b `missed_window` | stage reduce xong quá nhanh giữa 2 lần poll | `FORCE=1 KILL_FRAC=0.1 ./scripts/scale/30_e5_midshuffle.sh` |
| Hết giờ | — | Bỏ `e2-large-x1` hoặc `REPEAT_X1=2`. Giữ `drift-large-x3` + `export` |

Ghi mọi sự cố mới vào `sync.md` Mục 4, và thêm 1 mục nhật ký vào Mục 3 khi xong buổi.
