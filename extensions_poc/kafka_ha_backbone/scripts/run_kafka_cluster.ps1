<#
==============================================================================
KHỞI ĐỘNG CỤM KAFKA 3 BROKER (HA) + TÙY CHỌN SPARK/HDFS/ES (Windows PowerShell)
==============================================================================
Dùng: .\scripts\run_kafka_cluster.ps1 [-WithSpark] [-Down]
  (mặc định) : zookeeper + kafka, kafka-2, kafka-3 + kafka-init + kafka-ui   (tổng mem_limit ~4 GB)
  -WithSpark : thêm HDFS (checkpoint), Spark master + 1 worker, Elasticsearch (tổng mem_limit ~12.5 GB)
  -Down      : dừng toàn bộ dịch vụ của overlay (giữ volume)
==============================================================================
#>
param (
    [switch]$WithSpark,
    [switch]$Down
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
$Base = Join-Path $ProjectRoot "docker\docker-compose.yml"
$Overlay = Join-Path $ProjectRoot "docker\docker-compose.kafka-ha.yml"
$ComposeArgs = @("compose", "-f", $Base, "-f", $Overlay)

if ($Down) {
    docker @ComposeArgs down
    exit 0
}

Write-Host "[1/3] Kiểm tra cấu hình compose (gốc + overlay HA)..." -ForegroundColor Yellow
docker @ComposeArgs config > $null
if ($LASTEXITCODE -ne 0) { Write-Error "Cấu hình compose không hợp lệ"; exit 1 }

Write-Host "[2/3] Bật cụm Kafka 3 broker..." -ForegroundColor Yellow
docker @ComposeArgs up -d zookeeper kafka kafka-2 kafka-3 kafka-init kafka-ui
if ($WithSpark) {
    Write-Host "      Bật HDFS + Spark + Elasticsearch cho pipeline streaming..." -ForegroundColor Gray
    docker @ComposeArgs up -d namenode datanode1 datanode2 spark-master spark-worker-1 elasticsearch
}

Write-Host "[3/3] Chờ kafka-init tạo topic..." -ForegroundColor Yellow
for ($i = 0; $i -lt 40; $i++) {
    $status = docker inspect -f '{{.State.Status}}' kafka-init 2>$null
    if ($status -eq "exited") { break }
    Start-Sleep -Seconds 3
}
docker logs kafka-init --tail 30

Write-Host "----------------------------------------------------------------------" -ForegroundColor DarkGray
Write-Host " Kafka bootstrap (host)   : localhost:29092,localhost:29093,localhost:29094"
Write-Host " Kafka bootstrap (docker) : kafka:9092,kafka-2:9092,kafka-3:9092"
Write-Host " Kafka UI                 : http://localhost:8085"
if ($WithSpark) {
    Write-Host " Spark Master UI          : http://localhost:8080"
    Write-Host " Elasticsearch            : http://localhost:9200"
    Write-Host " -> Nộp job streaming     : .\scripts\submit_kafka_streaming_job.ps1"
}
Write-Host "----------------------------------------------------------------------" -ForegroundColor DarkGray
