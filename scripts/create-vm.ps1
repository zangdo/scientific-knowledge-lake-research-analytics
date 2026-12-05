<#
.SYNOPSIS
    Create a standardized Ubuntu 24.04 LTS Server VM in VirtualBox for Project 4 (K3s Node).
.EXAMPLE
    .\scripts\create-vm.ps1 -VmName k3s-node-1 -MemoryMB 16384 -Cpus 8 -IsoPath "D:\VMs\iso\ubuntu-24.04.5-live-server-amd64.iso" -BaseDir "D:\VMs"
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^k3s-node-[1-3]$')]
    [string]$VmName,

    [int]$MemoryMB = 16384,
    [int]$Cpus = 8,
    [int]$DiskSizeMB = 122880, # 120 GB dynamically allocated
    [string]$BaseDir = "D:\VMs",
    [string]$IsoPath = "D:\VMs\iso\ubuntu-24.04.5-live-server-amd64.iso",
    [string]$BridgeAdapter = ""
)

$ErrorActionPreference = "Stop"
$VBoxManage = "C:\Program Files\Oracle\VirtualBox\VBoxManage.exe"

if (-not (Test-Path $VBoxManage)) {
    throw "VBoxManage not found at $VBoxManage. Install Oracle.VirtualBox first."
}
if (-not (Test-Path $IsoPath)) {
    throw "Ubuntu ISO not found at $IsoPath."
}

# Auto-detect active physical NIC if not provided
if ([string]::IsNullOrWhiteSpace($BridgeAdapter)) {
    $nic = Get-NetAdapter | Where-Object {
        $_.Status -eq 'Up' -and $_.InterfaceDescription -notmatch 'VirtualBox|Hyper-V|Loopback|TAP|VPN|Tailscale'
    } | Sort-Object -Property @{Expression = { $_.Name -match 'Ethernet' }; Descending = $true } | Select-Object -First 1
    if (-not $nic) {
        throw "Could not auto-detect active physical network adapter. Pass -BridgeAdapter explicitly."
    }
    $BridgeAdapter = $nic.InterfaceDescription
    Write-Host "[INFO] Auto-detected Bridged NIC: $BridgeAdapter" -ForegroundColor Cyan
}

$vmDir = Join-Path $BaseDir $VmName
$vdiPath = Join-Path $vmDir "$VmName.vdi"
New-Item -ItemType Directory -Force -Path $vmDir | Out-Null

# Check if VM already exists
$existing = & $VBoxManage list vms | Select-String "`"$VmName`""
if ($existing) {
    throw "VM '$VmName' already exists in VirtualBox. Remove it first if you want to recreate it."
}

Write-Host "=== Creating VM '$VmName' ($Cpus vCPU, $MemoryMB MB RAM, $($DiskSizeMB/1024) GB VDI) ===" -ForegroundColor Green

& $VBoxManage createvm --name $VmName --ostype "Ubuntu_64" --basefolder $BaseDir --register
& $VBoxManage modifyvm $VmName `
    --memory $MemoryMB `
    --cpus $Cpus `
    --vram 16 `
    --graphicscontroller vmsvga `
    --ioapic on `
    --pae on `
    --rtcuseutc on `
    --boot1 dvd --boot2 disk --boot3 none --boot4 none `
    --nic1 bridged `
    --bridgeadapter1 "$BridgeAdapter" `
    --nictype1 virtio `
    --nicpromisc1 allow-all `
    --audio-enabled off `
    --clipboard-mode bidirectional

Write-Host "=== Creating 120 GB dynamic VDI at $vdiPath ===" -ForegroundColor Green
& $VBoxManage createmedium disk --filename "$vdiPath" --size $DiskSizeMB --format VDI --variant Standard

& $VBoxManage storagectl $VmName --name "SATA" --add sata --controller IntelAhci --portcount 2 --bootable on
& $VBoxManage storageattach $VmName --storagectl "SATA" --port 0 --device 0 --type hdd --medium "$vdiPath"
& $VBoxManage storageattach $VmName --storagectl "SATA" --port 1 --device 0 --type dvddrive --medium "$IsoPath"

Write-Host ""
Write-Host "==============================================================================" -ForegroundColor Green
Write-Host " VM '$VmName' created successfully!" -ForegroundColor Green
Write-Host " Location : $vmDir"
Write-Host " Bridge   : $BridgeAdapter"
Write-Host " Next     : Start VM with: & '$VBoxManage' startvm $VmName"
Write-Host "            Install Ubuntu Server with user 'bigdata', hostname '$VmName', OpenSSH enabled."
Write-Host "==============================================================================" -ForegroundColor Green
