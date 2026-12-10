# Project 4 — Hướng Dẫn Chuẩn Hóa & Đồng Bộ 3 Node (Windows → K3s Cluster)

> **Dành cho thành viên & AI Agent trên cả 3 máy Windows:**
> File này là **nguồn chân lý duy nhất (Single Source of Truth)** để chuẩn bị đồng bộ cả 3 máy Windows trước khi tập hợp mạng LAN dựng cluster phân tán **K3s** cho **Project 4: Scientific Knowledge Lake (OpenAlex)**.
>
> **Nguyên tắc:** Chưa cần chốt máy nào làm Master. Cả 3 máy cài đặt **giống hệt nhau (node-agnostic)**. Khi 3 máy nối chung mạng LAN, chỉ cần chạy 1 lệnh chọn 1 máy làm K3s Server (Master) và 2 máy còn lại chạy 1 lệnh join K3s Agent (Worker).

---

## 1. Bối Cảnh & Kiến Trúc Mục Tiêu

- **Đề tài:** Project 4 — *Scientific Knowledge Lake: Large-Scale Research Analytics* (OpenAlex, mục tiêu 20–60 GB).
- **Stack phân tán:** `OpenAlex S3 → Python Downloader (uv) → Distributed MinIO (3 nodes × 2 disks) → Apache Iceberg (REST Catalog + Postgres) → Apache Spark on K3s (+ History Server) → Trino (1 Coord + 2 Workers) → Apache Superset`.
- **Hạ tầng:** 3 máy Windows chạy **VirtualBox + Ubuntu 24.04 LTS Server VM (Bridged Adapter)** để mỗi node có **IP LAN thật** và nhân Linux chuẩn cho K3s/Flannel/MinIO/Spark.

---

## 2. Quy Ước Chuẩn Bắt Buộc Trên Cả 3 Máy (Để Đồng Bộ 100%)

Mọi máy PHẢI tuân thủ đúng các thông số cố định sau để script tự động và SSH/K8s hoạt động trơn tru:

| Tham số | Giá trị chuẩn hóa | Ghi chú |
| :--- | :--- | :--- |
| **OS trong VM** | **Ubuntu 24.04 LTS Server (amd64)** | Nhẹ, không tốn RAM cho GUI |
| **Username trong VM** | `bigdata` | Dùng chung cho cả 3 node để tiện SSH / script |
| **Hostname trong VM** | `k3s-node-1`, `k3s-node-2`, `k3s-node-3` | Mỗi máy chọn 1 số chưa dùng trong bảng Mục 7 |
| **Network VM** | **Adapter 1: Bridged Adapter** | **KHÔNG dùng NAT**; chọn card mạng Ethernet (hoặc Wi-Fi tạm lúc cài) |
| **Virtual Disk (VDI)** | **120 GB** (Dynamically allocated) | Đặt trên phân vùng còn trống nhiều nhất (ví dụ `D:\VMs\k3s-node\`) |
| **RAM cấp cho VM** | **60–65% RAM máy thật** | VD: máy 24 GB → cấp **16 GB**; máy 16 GB → cấp **10–11 GB** |
| **CPU cấp cho VM** | **50–65% số luồng máy thật** | VD: máy 12 luồng → cấp **6–8 vCPU**; máy 8 luồng → cấp **4–6 vCPU** |
| **Thư mục lưu trữ trong VM** | `/data/minio/disk1`, `/data/minio/disk2`, `/data/spark-local` | Tạo tự động bởi `scripts/setup-node.sh` |

---

## 3. Hướng Dẫn Từng Bước Cho AI Agent Trên Mỗi Máy Windows

### Bước 1: Kiểm tra phần cứng & phần mềm hiện có trên máy Windows
Chạy PowerShell để kiểm tra cấu hình máy và ghi nhận vào bảng ở **Mục 7**:

```powershell
$os = Get-CimInstance Win32_OperatingSystem
$cpu = Get-CimInstance Win32_Processor | Select-Object -First 1
Write-Output "OS: $($os.Caption) | CPU: $($cpu.Name) ($($cpu.NumberOfCores)C/$($cpu.NumberOfLogicalProcessors)T) | RAM: $([math]::Round($os.TotalVisibleMemorySize/1MB, 1)) GB"
Get-PSDrive -PSProvider FileSystem | Select-Object Name, @{N='FreeGB';E={[math]::Round($_.Free/1GB,1)}} | Format-Table -AutoSize
foreach ($cmd in @('git','uv','kubectl','helm','VBoxManage')) {
    $c = Get-Command $cmd -ErrorAction SilentlyContinue
    Write-Output "$cmd : $(if ($c) { $c.Source } else { 'MISSING' })"
}
```

### Bước 2: Cài đặt các công cụ Fundamental trên Windows Host
Cài đủ 5 công cụ sau trên **cả 3 máy Windows** (bỏ qua công cụ nào máy đã có):

1. **uv** (Python package/runtime manager):
   ```powershell
   powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
   ```
2. **Git, kubectl, Helm, VirtualBox** (cài qua `winget` — chấp nhận UAC khi Windows hỏi):
   ```powershell
   winget install --id Git.Git -e --source winget
   winget install --id Kubernetes.kubectl -e --source winget
   winget install --id Helm.Helm -e --source winget
   winget install --id Oracle.VirtualBox -e --source winget
   ```
3. Mở lại PowerShell mới và kiểm tra:
   ```powershell
   git --version; uv --version; kubectl version --client; helm version; & "C:\Program Files\Oracle\VirtualBox\VBoxManage.exe" --version
   ```

> **Lưu ý cho Agent:** Nếu `VBoxManage` chưa nằm trong `PATH`, thêm `C:\Program Files\Oracle\VirtualBox` vào User `PATH` hoặc gọi bằng đường dẫn đầy đủ.

---

### Bước 3: Tạo máy ảo Ubuntu 24.04 LTS Server trong VirtualBox
1. Tải ISO **Ubuntu 24.04.5 LTS Server (amd64)** vào ổ trống lớn nhất (ví dụ `D:\VMs\iso\`):
   ```powershell
   New-Item -ItemType Directory -Force -Path "D:\VMs\iso" | Out-Null
   curl.exe -L --fail --continue-at - -o "D:\VMs\iso\ubuntu-24.04.5-live-server-amd64.iso" "https://releases.ubuntu.com/24.04/ubuntu-24.04.5-live-server-amd64.iso"
   ```
2. Chạy script chuẩn hóa `scripts/create-vm.ps1` để tạo VM tự động (tự nhận card mạng Bridged, đặt 120 GB VDI trên `D:\VMs\`):
   ```powershell
   # Ví dụ trên máy 24 GB RAM / 12 luồng (máy 16 GB RAM chỉnh -MemoryMB 10240 -Cpus 6):
   .\scripts\create-vm.ps1 -VmName k3s-node-1 -MemoryMB 16384 -Cpus 8 -IsoPath "D:\VMs\iso\ubuntu-24.04.5-live-server-amd64.iso" -BaseDir "D:\VMs"
   ```
   *(Hoặc tạo thủ công trong VirtualBox với: RAM 60–65% host, CPU 50–65% host, 120 GB VDI dynamic, Adapter 1 = **Bridged Adapter**).*
3. Khởi động VM (`& "C:\Program Files\Oracle\VirtualBox\VBoxManage.exe" startvm k3s-node-1`) và cài Ubuntu Server:
   - **Mẹo cài siêu nhanh (~2–3 phút, tránh kẹt `vn.archive.ubuntu.com`):** Tạm ngắt mạng VM lúc cài (bỏ tích *Devices → Network → Connect Network Adapter* hoặc chạy `VBoxManage modifyvm <vm> --cableconnected1 off`) rồi chọn *Continue without network* — bộ cài sẽ lấy 100% gói từ file ISO 3.8 GB. Cài xong bật lại mạng (`setlinkstate1 on`); nếu `ip -4 addr` chưa có IP LAN, chạy nhanh trong VM:
     ```bash
     printf "network:\n  version: 2\n  ethernets:\n    enp0s3:\n      dhcp4: true\n" | sudo tee /etc/netplan/01-netcfg.yaml && sudo chmod 600 /etc/netplan/01-netcfg.yaml && sudo netplan apply
     ```
   - Username: `bigdata`
   - Server name (hostname): `k3s-node-1` *(hoặc `2` / `3`)*
   - **BẮT BUỘC tích chọn:** `[X] Install OpenSSH server`
   - **KHÔNG** cần tích chọn các snap (Docker/MicroK8s/...) trong màn hình Featured Server Snaps — script sẽ cài bản chuẩn sau.
   - Disk layout: Chọn **Use an entire disk** — **LƯU Ý:** bỏ tích **Set up this disk as an LVM group** (hoặc mở rộng LV 100%) để phân vùng `/` dùng hết 120 GB ngay từ đầu!

---

### Bước 4: Chuẩn hóa Node Linux (Chạy chung 1 script trên cả 3 VM)
SSH vào VM từ Windows PowerShell (`ssh bigdata@<VM_IP>`), clone repo project này (hoặc copy file `scripts/setup-node.sh` vào VM) rồi chạy:

```bash
chmod +x scripts/setup-node.sh
sudo ./scripts/setup-node.sh
```

Script `scripts/setup-node.sh` sẽ thực hiện đồng nhất trên cả 3 node:
- Cài gói nền tảng: `curl`, `wget`, `git`, `jq`, `htop`, `iotop`, `net-tools`, `open-iscsi`, `nfs-common`, `ca-certificates`, `gnupg`.
- Tắt `swap` vĩnh viễn (bắt buộc cho Kubernetes).
- Bật kernel modules (`overlay`, `br_netfilter`) và cấu hình `sysctl` cho mạng K8s (`net.ipv4.ip_forward=1`).
- Cài **Docker Engine** (để build/load image Spark + Iceberg đồng nhất).
- Tạo sẵn thư mục dữ liệu chuẩn:
  - `/data/minio/disk1`
  - `/data/minio/disk2`
  - `/data/spark-local`
- Tắt tường lửa `ufw` (trong môi trường mạng LAN lab) để tránh chặn cổng Flannel VXLAN (`8472/udp`), K3s API (`6443`), Kubelet (`10250`), MinIO (`9000-9001`), Trino (`8080`).

---

## 4. Checklist Xác Nhận Node Đã Sẵn Sàng (Definition of Ready)

Trước khi báo xong trên 1 máy, chạy các lệnh kiểm tra sau bên trong VM và xác nhận tất cả đều PASS:

```bash
hostname                                   # Phải là k3s-node-1 / 2 / 3
ip -4 addr show | grep inet                # Có IP LAN dạng 192.168.x.x (không phải 10.0.2.15 của NAT)
free -h                                    # Swap = 0B, RAM đúng mức đã cấp
df -h /                                    # Phân vùng gốc (/) nhìn thấy gần đủ ~115-120 GB
docker --version                           # Docker cài thành công
ls -ld /data/minio/disk1 /data/minio/disk2 /data/spark-local  # Cả 3 thư mục tồn tại
```

### 4.1. Tắt máy ảo an toàn & Lưu ý khi khởi động lại (lúc tập hợp 3 máy)
- **Cách tắt chuẩn (KHÔNG bấm nút X chọn *Power off the machine* để tránh hỏng ổ đĩa/Docker):**
  - Trong VM chạy: `sudo poweroff` *(hoặc từ Windows: `VBoxManage controlvm <vm> acpipowerbutton`, hoặc bấm X chọn **Send the shutdown signal**)*.
- **Khuyến nghị tạo Snapshot sạch:** Sau khi tắt máy hoàn toàn, trong VirtualBox bấm **Snapshots → Take** đặt tên `clean-node-ready` (mất 2 giây) để nếu cấu hình K3s lỗi có thể quay lại trạng thái sạch ngay.
- **Lưu ý quan trọng khi mang 3 máy ra mạng LAN chung để khởi động lại:**
  1. **Đổi Card mạng Bridged (nếu chuyển từ Wi-Fi sang dây LAN):** Trước khi Start VM, vào **Settings → Network → Adapter 1** đổi trường **Name** sang đúng card **Ethernet** (hoặc card đang nối mạng LAN chung của 3 máy).
  2. **Kiểm tra lại IP mới:** Do VM đang dùng DHCP, sang router/mạng khác IP sẽ đổi. Sau khi bật VM, chạy `hostname -I` để lấy IP LAN mới nhất trước khi cài/join K3s.
  3. **Sửa lỗi lệch múi giờ/thời gian (nếu có):** K8s/MinIO rất nhạy cảm với lệch giờ giữa 3 node; đảm bảo 3 VM có mạng để tự đồng bộ NTP (`timedatectl status`).

---

## 5. Giai Đoạn Sau: Lệnh Ghép 3 Máy Thành Cluster K3s (Chưa Chạy Ngay)

> **CHỈ CHẠY PHẦN NÀY** khi cả 3 máy đã tập hợp trên cùng 1 mạng LAN (ưu tiên cắm dây Ethernet) và đã chọn được máy mạnh nhất làm Master.

### 5.1. Trên máy được chọn làm Master (**đã cài xong trên `k3s-node-3` — `v1.37.3+k3s1` Ready**)
```bash
curl -sfL https://get.k3s.io | sh -s - server \
  --write-kubeconfig-mode 644 \
  --tls-san <MASTER_LAN_IP>

# Lấy token để 2 máy kia join:
sudo cat /var/lib/rancher/k3s/server/node-token
```

### 5.2. Trên 2 máy còn lại (`k3s-node-2` và `k3s-node-3`)
```bash
curl -sfL https://get.k3s.io | K3S_URL=https://<MASTER_LAN_IP>:6443 K3S_TOKEN=<NODE_TOKEN> sh -
```

### 5.3. Kiểm tra cluster từ Master (hoặc copy `/etc/rancher/k3s/k3s.yaml` về Windows `C:\Users\<User>\.kube\config` đổi `127.0.0.1` thành `<MASTER_LAN_IP>`)
```bash
kubectl get nodes -o wide
```
Kết quả kỳ vọng: cả 3 node (`k3s-node-1`, `k3s-node-2`, `k3s-node-3`) đều ở trạng thái `Ready`.

---

## 6. Ghi Chú Đồng Bộ Git Giữa Các Máy

- Mỗi máy sau khi hoàn thành **Bước 1 → Bước 4**, hãy cập nhật dòng tương ứng của mình trong bảng **Mục 7** bên dưới, rồi `git commit` và `git push` lên repo chung để các máy khác / agent khác biết trạng thái cụm.
- **Không commit** file dữ liệu lớn (`.gz`, `.parquet`, ISO Ubuntu, file `.vdi`).
- Nhật ký công việc từng node, thông tin truy cập (IP/SSH/snapshot) và các sự cố đã gặp được ghi trong **[`sync.md`](./sync.md)**. Đọc trước khi làm, ghi thêm sau khi làm.

---

## 7. Bảng Theo Dõi Trạng Thái 3 Máy (Cập Nhật Khi Đồng Bộ)

| Node | Chủ máy | Host OS / CPU / RAM | Ổ trống | VM Specs (vCPU / RAM / Disk) | Host Tools (`git/uv/kubectl/helm/VBox`) | VM `setup-node.sh` | Trạng thái |
| :--- | :--- | :--- | :--- | :--- | :---: | :---: | :---: |
| `k3s-node-1` | Máy 1 (hiện tại) | Win 11 Home / i5-12450H (8C/12T) / 24 GB | C: 108 GB, D: 243 GB | **4 vCPU / 10 GB / 120 GB** (`D:\VMs\k3s-node-1`, Bridged) | **DONE** (`git 2.56.1`, `uv 0.13.13`, `kubectl 1.37.3`, `helm 4.3.2`, `VBox 7.2.22`, `gh 2.106.1`) | **DONE** (Docker `29.10.1`, Swap `0B`, `/` `118 GB`, `/data/*` OK) | `K3s Agent joined` (`192.168.1.244`, `v1.37.3+k3s1`) |
| `k3s-node-2` | Máy 2 | Win 11 Home / i9-12900H (14C/20T) / 16 GB | C: 33 GB, D: 282 GB | **4 vCPU / 10 GB / 120 GB** (`D:\VMs\k3s-node-2`, Bridged; 10 → 6 vCPU ngày 2026-12-07, 6 → 4 vCPU ngày 2026-12-08 để đồng nhất 4 vCPU cả cụm) | **DONE** (`git 2.51.2`, `uv 0.13.13`, `kubectl 1.36.1`, `helm 4.3.2`, `VBox 7.2.22`, `gh 2.103.3`) | **DONE** (Docker `29.10.1`, Swap `0B`, `/` `118 GB`, `/data/*` OK, snapshot `clean-node-ready`) | `K3s Agent joined` (`192.168.1.241`, `v1.37.3+k3s1`) |
| `k3s-node-3` | Máy 3 (`DESKTOP-MHFC8K5`, remote) | Win 11 Pro / i7-12850HX (16C/24T) / 32 GB | C: 320 GB, D: 472 GB | **4 vCPU / 16 GB / 120 GB** (`D:\VMs\k3s-node-2` on D:, Bridged qua Wi-Fi `Giai Tich 4`, SATA, **`paravirtprovider=kvm` + `hpet=off`** để guest lấy đúng tần số TSC) | **DONE** (`git 2.56.1`, `uv 0.13.13`, `kubectl 1.37.3`, `helm 4.3.3`, `VBox 7.2.22`) | **DONE** (Docker `29.10.1`, Swap `0B`, `/` `116 GB`, `/data/*` OK) | `K3s Master Ready` (`192.168.1.242` tĩnh, `v1.37.3+k3s1`) |
