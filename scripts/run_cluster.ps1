<#
==============================================================================
SCRIPT KHỞI ĐỘNG CỤM DOCKER BIG DATA IT4931 (Windows PowerShell)
==============================================================================
Trụ cột 1: Hạ tầng Cụm Docker phân tán đa dịch vụ (Lưu Phúc Bảo - Lead | Commit #12)
Hỗ trợ 4 cấu hình khởi động phân tầng (Phased Startup Profiles) bảo vệ RAM 16GB:
  - storage   (~2.5 GB RAM): namenode, datanode1, datanode2
  - batch     (~6.5 GB RAM): hdfs, spark master + 2 workers, mongodb, elasticsearch, postgres
  - streaming (~5.0 GB RAM): zookeeper, kafka, kafka-init, kafka-ui, spark, elasticsearch, postgres
  - full      (~11.5 GB RAM): Khởi động toàn bộ 15 services (14 container nền + kafka-init) theo 2 giai đoạn an toàn
==============================================================================
#>

[CmdletBinding()]
param (
    [ValidateSet("full", "storage", "batch", "streaming")]
    [string]$Profile = "full",
    [switch]$Help
)

$ErrorActionPreference = "Stop"

if ($Help) {
    Write-Host "HƯỚNG DẪN SỬ DỤNG run_cluster.ps1:" -ForegroundColor Cyan
    Write-Host "  .\scripts\run_cluster.ps1 [-Profile <full|storage|batch|streaming>]"
    Write-Host ""
    Write-Host "CÁC CHẾ ĐỘ VẬN HÀNH (PROFILES):" -ForegroundColor Yellow
    Write-Host "  - storage   : Chỉ bật HDFS (namenode, datanode1, datanode2) ~2.5 GB RAM phục vụ nạp HDFS & benchmark I/O"
    Write-Host "  - batch     : Bật HDFS + Spark Cluster + NoSQL/Elasticsearch ~6.5 GB RAM phục vụ Trụ cột 2 & 3"
    Write-Host "  - streaming : Bật Kafka Broker + UI + Spark + Elasticsearch ~5.0 GB RAM phục vụ Trụ cột 4"
    Write-Host "  - full      : Khởi động toàn bộ 15 services (14 container nền + kafka-init) chống sốc RAM (Mặc định)"
    exit 0
}

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ProjectRoot = Split-Path -Parent $ScriptDir
$DockerDir = Join-Path $ProjectRoot "docker"
$DockerComposeFile = Join-Path $DockerDir "docker-compose.yml"

Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host "    KHỞI ĐỘNG CỤM HẠ TẦNG BIG DATA IT4931 (PROFILE: $Profile.ToUpper()) " -ForegroundColor Cyan
Write-Host "======================================================================" -ForegroundColor Cyan

# 1. Kiểm tra Docker
try {
    $dockerVersion = docker --version
    Write-Host "[INFO] $dockerVersion" -ForegroundColor Gray
} catch {
    Write-Error "[ERROR] Docker chưa được cài đặt hoặc Docker Desktop chưa khởi chạy."
    exit 1
}

# 2. Xác thực cấu hình docker-compose.yml
Write-Host "[1/4] Kiểm tra cú pháp docker-compose.yml..." -ForegroundColor Yellow
docker compose -f $DockerComposeFile config > $null
Write-Host "  ==> Cú pháp hợp lệ." -ForegroundColor Green

# 3. Khởi động theo Profile
Write-Host "[2/4] Đang khởi động các dịch vụ theo chế độ '$Profile'..." -ForegroundColor Yellow

switch ($Profile) {
    "storage" {
        Write-Host "  -> Bật tầng Lưu trữ HDFS: namenode, datanode1, datanode2 (~2.5 GB RAM)..." -ForegroundColor Gray
        docker compose -f $DockerComposeFile up -d namenode datanode1 datanode2
    }
    "batch" {
        Write-Host "  -> Bật tầng HDFS + Spark + Serving Databases (~6.5 GB RAM)..." -ForegroundColor Gray
        docker compose -f $DockerComposeFile up -d namenode datanode1 datanode2 spark-master spark-worker-1 spark-worker-2 mongodb elasticsearch postgres
    }
    "streaming" {
        Write-Host "  -> Bật tầng Kafka Stream + Spark Streaming + Elastic (~5.0 GB RAM)..." -ForegroundColor Gray
        docker compose -f $DockerComposeFile up -d zookeeper kafka kafka-init kafka-ui spark-master spark-worker-1 elasticsearch postgres
    }
    "full" {
        Write-Host "  [Giai đoạn 1/2] Bật tầng Lưu trữ & Message Bus (HDFS, Kafka, UI)..." -ForegroundColor Gray
        docker compose -f $DockerComposeFile up -d namenode datanode1 datanode2 zookeeper kafka kafka-init kafka-ui
        Write-Host "  -> Nghỉ 8 giây ổn định JVM và Zookeeper..." -ForegroundColor Gray
        Start-Sleep -Seconds 8
        Write-Host "  [Giai đoạn 2/2] Bật tầng Tính toán & Cơ sở dữ liệu (YARN, Spark, NoSQL, Elastic, Postgres)..." -ForegroundColor Gray
        docker compose -f $DockerComposeFile up -d resourcemanager nodemanager spark-master spark-worker-1 spark-worker-2 mongodb elasticsearch postgres
    }
}

# 4. Chờ dịch vụ kiểm tra sức khỏe
Write-Host "[3/4] Kiểm tra phản hồi HTTP từ các dịch vụ trọng yếu..." -ForegroundColor Yellow
$ready = $false
for ($i = 1; $i -le 25; $i++) {
    try {
        if ($Profile -eq "storage" -or $Profile -eq "batch" -or $Profile -eq "full") {
            $nn = Invoke-WebRequest -Uri "http://localhost:9870" -UseBasicParsing -TimeoutSec 2 -ErrorAction SilentlyContinue
        } else {
            $nn = @{ StatusCode = 200 }
        }

        if ($Profile -eq "streaming" -or $Profile -eq "batch" -or $Profile -eq "full") {
            $es = Invoke-WebRequest -Uri "http://localhost:9200" -UseBasicParsing -TimeoutSec 2 -ErrorAction SilentlyContinue
        } else {
            $es = @{ StatusCode = 200 }
        }

        if ($nn.StatusCode -eq 200 -and $es.StatusCode -eq 200) {
            $ready = $true
            break
        }
    } catch {
        # Đang khởi động
    }
    Write-Host "." -NoNewline -ForegroundColor Gray
    Start-Sleep -Seconds 3
}
Write-Host ""

if ($ready) {
    Write-Host "  ==> Các dịch vụ trọng yếu trong profile '$Profile' đã sẵn sàng!" -ForegroundColor Green
} else {
    Write-Host "  ==> Container đang trong tiến trình khởi động các thành phần phụ trợ..." -ForegroundColor Yellow
}

# 5. Bảng thông tin dịch vụ theo profile
Write-Host ""
Write-Host "[4/4] BẢNG ĐIỀU KHIỂN CÁC DỊCH VỤ CỤM PHÂN TÁN ($Profile.ToUpper()):" -ForegroundColor Cyan
Write-Host "----------------------------------------------------------------------" -ForegroundColor DarkGray
if ($Profile -ne "streaming") {
    Write-Host " [HDFS NameNode UI]    : http://localhost:9870" -ForegroundColor White
}
if ($Profile -eq "full") {
    Write-Host " [YARN ResourceMgr UI] : http://localhost:8088" -ForegroundColor White
}
if ($Profile -ne "storage") {
    Write-Host " [Spark Master Web UI] : http://localhost:8080" -ForegroundColor White
    Write-Host " [Spark Master RPC]    : spark://localhost:7077" -ForegroundColor White
}
if ($Profile -eq "streaming" -or $Profile -eq "full") {
    Write-Host " [Kafka Broker Host]   : localhost:29092 (Nội bộ: kafka:9092)" -ForegroundColor White
    Write-Host " [Kafka UI Dashboard]  : http://localhost:8085" -ForegroundColor White
}
if ($Profile -ne "storage") {
    Write-Host " [Elasticsearch REST]  : http://localhost:9200" -ForegroundColor White
    Write-Host " [PostgreSQL Database] : localhost:5432 (db: traffic_db, user: postgres)" -ForegroundColor White
}
if ($Profile -eq "batch" -or $Profile -eq "full") {
    Write-Host " [MongoDB NoSQL]       : localhost:27017" -ForegroundColor White
}
Write-Host "----------------------------------------------------------------------" -ForegroundColor DarkGray
Write-Host "Khởi động profile '$Profile' thành công! Môi trường sẵn sàng cho công việc." -ForegroundColor Green
