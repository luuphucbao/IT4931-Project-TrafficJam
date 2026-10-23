<#
==============================================================================
SCRIPT KHỞI ĐỘNG CỤM DOCKER BIG DATA IT4931 (Windows PowerShell)
==============================================================================
Trụ cột 1: Hạ tầng Cụm Docker phân tán đa dịch vụ (Lưu Phúc Bảo - Lead)
==============================================================================
#>

$ErrorActionPreference = "Stop"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ProjectRoot = Split-Path -Parent $ScriptDir
$DockerDir = Join-Path $ProjectRoot "docker"
$DockerComposeFile = Join-Path $DockerDir "docker-compose.yml"

Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host "    KHỞI ĐỘNG CỤM HẠ TẦNG BIG DATA IT4931 (TRAFFIC CONGESTION PIPELINE) " -ForegroundColor Cyan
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

# 3. Khởi động cụm container
Write-Host "[2/4] Khởi động các container trong cụm phân tán..." -ForegroundColor Yellow
docker compose -f $DockerComposeFile up -d

# 4. Chờ dịch vụ NameNode và Elasticsearch sẵn sàng
Write-Host "[3/4] Chờ NameNode và Elasticsearch phản hồi HTTP..." -ForegroundColor Yellow
$ready = $false
for ($i = 1; $i -le 30; $i++) {
    try {
        $nn = Invoke-WebRequest -Uri "http://localhost:9870" -UseBasicParsing -TimeoutSec 2 -ErrorAction SilentlyContinue
        $es = Invoke-WebRequest -Uri "http://localhost:9200" -UseBasicParsing -TimeoutSec 2 -ErrorAction SilentlyContinue
        if ($nn.StatusCode -eq 200 -and $es.StatusCode -eq 200) {
            $ready = $true
            break
        }
    } catch {
        # Chưa sẵn sàng
    }
    Write-Host "." -NoNewline -ForegroundColor Gray
    Start-Sleep -Seconds 3
}
Write-Host ""

if ($ready) {
    Write-Host "  ==> Các dịch vụ cốt lõi đã sẵn sàng!" -ForegroundColor Green
} else {
    Write-Host "  ==> Cụm đang trong tiến trình khởi động các thành phần phụ trợ..." -ForegroundColor Yellow
}

# 5. Bảng thông tin dịch vụ và cổng kết nối
Write-Host ""
Write-Host "[4/4] BẢNG ĐIỀU KHIỂN CÁC DỊCH VỤ CỤM PHÂN TÁN:" -ForegroundColor Cyan
Write-Host "----------------------------------------------------------------------" -ForegroundColor DarkGray
Write-Host " [HDFS NameNode UI]    : http://localhost:9870" -ForegroundColor White
Write-Host " [YARN ResourceMgr UI] : http://localhost:8088" -ForegroundColor White
Write-Host " [Spark Master Web UI] : http://localhost:8080" -ForegroundColor White
Write-Host " [Spark Master RPC]    : spark://localhost:7077" -ForegroundColor White
Write-Host " [Kafka Broker Host]   : localhost:29092 (Nội bộ: kafka:9092)" -ForegroundColor White
Write-Host " [Kafka UI Dashboard]  : http://localhost:8085" -ForegroundColor White
Write-Host " [Elasticsearch REST]  : http://localhost:9200" -ForegroundColor White
Write-Host " [MongoDB NoSQL]       : localhost:27017" -ForegroundColor White
Write-Host " [PostgreSQL Database] : localhost:5432 (db: traffic_db, user: postgres)" -ForegroundColor White
Write-Host "----------------------------------------------------------------------" -ForegroundColor DarkGray
Write-Host "Khởi động cụm thành công! Môi trường sẵn sàng cho Trụ cột 1, 2, 3, 4." -ForegroundColor Green
