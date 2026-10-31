<#
==============================================================================
SCRIPT NẠP DỮ LIỆU LÔ LÊN HỒ DỮ LIỆU HDFS (Windows PowerShell)
==============================================================================
Trụ cột 1: Hạ tầng & Thu thập Dữ liệu (Lưu Phúc Bảo - Lead | Commit #11)
==============================================================================
#>

$ErrorActionPreference = "Stop"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ProjectRoot = Split-Path -Parent $ScriptDir

Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host "    PIPELINE NẠP DỮ LIỆU LÔ LÊN HỒ DỮ LIỆU HDFS (MONTHLY PARTITIONING) " -ForegroundColor Cyan
Write-Host "======================================================================" -ForegroundColor Cyan

# 1. Kiểm tra Docker & Container NameNode
Write-Host "[1/3] Kiểm tra trạng thái hoạt động của Hadoop NameNode..." -ForegroundColor Yellow
$containerRunning = $false
try {
    $runningNames = docker ps --format "{{.Names}}"
    if ($runningNames -contains "namenode") {
        $containerRunning = $true
    }
} catch {
    # Docker daemon chưa chạy
}

if (-not $containerRunning) {
    Write-Host "[CẢNH BÁO] Container 'namenode' chưa hoạt động hoặc Docker chưa chạy." -ForegroundColor Yellow
    Write-Host "Chuyển sang chế độ mô phỏng kiểm định đường dẫn và cấu trúc dữ liệu (Dry-Run)..." -ForegroundColor Gray
    python "$ProjectRoot/src/01_ingestion_hdfs/hdfs_batch_ingestor.py" --mode dry-run
    exit 0
}

Write-Host "  ==> Hadoop NameNode đang hoạt động bình thường." -ForegroundColor Green

# 2. Thực thi script nạp dữ liệu bằng Python
Write-Host "[2/3] Chạy pipeline nạp dữ liệu phân vùng theo tháng..." -ForegroundColor Yellow
python "$ProjectRoot/src/01_ingestion_hdfs/hdfs_batch_ingestor.py" --mode docker

# 3. Thẩm định phân vùng và sức khỏe khối dữ liệu HDFS
Write-Host ""
Write-Host "[3/3] Thẩm định dữ liệu trên HDFS:" -ForegroundColor Yellow
Write-Host "  -> Phân vùng Taxi Parquet:" -ForegroundColor Gray
docker exec namenode hdfs dfs -du -h /bigdata/traffic/raw/taxi/year=2024
Write-Host "  -> Phân vùng Benchmark CSV (nếu có):" -ForegroundColor Gray
docker exec namenode hdfs dfs -du -h /bigdata/traffic/raw/benchmark_csv/year=2024
Write-Host ""
docker exec namenode hdfs fsck /bigdata/traffic/raw -files -blocks

Write-Host "======================================================================" -ForegroundColor Green
Write-Host "  ==> Hoàn tất pipeline nạp dữ liệu lô HDFS (Commit #11)!" -ForegroundColor Green
Write-Host "======================================================================" -ForegroundColor Green
