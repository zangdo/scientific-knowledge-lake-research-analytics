#!/usr/bin/env bash
# ==============================================================================
# Project 4 (OpenAlex Scientific Knowledge Lake)
# Universal Node Preparation Script for Ubuntu 24.04 LTS (Node-Agnostic)
# Run identically on ALL 3 VMs before choosing K3s Master vs Workers.
# Usage: sudo ./scripts/setup-node.sh
# ==============================================================================

set -euo pipefail

if [[ $EUID -ne 0 ]]; then
  echo "[ERROR] Please run this script with sudo: sudo $0"
  exit 1
fi

TARGET_USER="${SUDO_USER:-bigdata}"

echo "=== [1/6] Updating apt & installing fundamental packages ==="
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y \
  curl wget git jq htop iotop net-tools ca-certificates gnupg lsb-release \
  openssh-server open-iscsi nfs-common apt-transport-https

systemctl enable --now ssh
systemctl enable --now iscsid

echo "=== [2/6] Disabling swap permanently (required for Kubernetes) ==="
swapoff -a || true
sed -i.bak '/\sswap\s/s/^/#/' /etc/fstab

echo "=== [3/6] Configuring kernel modules & sysctl for K3s networking ==="
cat <<EOF >/etc/modules-load.d/k8s.conf
overlay
br_netfilter
EOF
modprobe overlay
modprobe br_netfilter

cat <<EOF >/etc/sysctl.d/99-k8s.conf
net.bridge.bridge-nf-call-iptables  = 1
net.bridge.bridge-nf-call-ip6tables = 1
net.ipv4.ip_forward                 = 1
vm.max_map_count                    = 262144
fs.inotify.max_user_watches         = 524288
fs.inotify.max_user_instances       = 512
EOF
sysctl --system

echo "=== [4/6] Installing Docker Engine (for building/loading custom Spark+Iceberg images) ==="
if ! command -v docker >/dev/null 2>&1; then
  install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
  chmod a+r /etc/apt/keyrings/docker.asc
  echo \
    "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu \
    $(. /etc/os-release && echo "$VERSION_CODENAME") stable" > /etc/apt/sources.list.d/docker.list
  apt-get update -y
  apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
fi
systemctl enable --now docker
if id "$TARGET_USER" >/dev/null 2>&1; then
  usermod -aG docker "$TARGET_USER"
fi

echo "=== [5/6] Creating standardized local storage directories for MinIO & Spark ==="
mkdir -p /data/minio/disk1 /data/minio/disk2 /data/spark-local
chmod -R 777 /data/minio /data/spark-local

echo "=== [6/6] Disabling UFW for lab LAN cluster communication ==="
if command -v ufw >/dev/null 2>&1; then
  ufw disable || true
fi

echo ""
echo "=============================================================================="
echo " NODE PREPARATION COMPLETE!"
echo " Hostname : $(hostname)"
echo " IP(s)    : $(hostname -I)"
echo " Swap     : $(free -h | awk '/Swap:/ {print $2}')"
echo " Root disk: $(df -h / | awk 'NR==2 {print $2 " total, " $4 " available"}')"
echo " Storage  : /data/minio/disk1, /data/minio/disk2, /data/spark-local"
echo " Docker   : $(docker --version)"
echo " Next     : Reboot once (or re-login for docker group), then wait for LAN K3s join."
echo "=============================================================================="
