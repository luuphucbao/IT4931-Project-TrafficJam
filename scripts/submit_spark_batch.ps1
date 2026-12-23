<#
==============================================================================
SCRIPT NỘP JOB PYSPARK LÊN CỤM SPARK STANDALONE DOCKER (Windows PowerShell)
==============================================================================
Trụ cột 1: Hạ tầng & Điều phối Tính toán Phân tán (Lưu Phúc Bảo - Lead)
Ví dụ:
  .\scripts\submit_spark_batch.ps1 -Script src/02_nosql_elasticsearch_etl/spark_taxi_etl.py --engine pyspark
  .\scripts\submit_spark_batch.ps1 -Script src/04_streaming_dashboard/spark_streaming_pipeline.py --mode cluster
==============================================================================
#>

[CmdletBinding()]
param (
    [Parameter(Mandatory = $true, Position = 0)]
    [string]$Script,

    [string]$Container = "spark-master",
    [string]$Master = "spark://spark-master:7077",

    [switch]$IncludeKafka,

    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$ScriptArgs
)

$ErrorActionPreference = "Stop"

# Chuẩn hóa đường dẫn script sang đường dẫn gắn kết /opt/src/... bên trong container
$normScript = ($Script -replace "\\", "/").TrimStart("./")
if ($normScript.StartsWith("src/")) {
    $containerScript = "/opt/$normScript"
} elseif ($normScript.StartsWith("/opt/src/")) {
    $containerScript = $normScript
} else {
    $containerScript = "/opt/src/$normScript"
}

# docker exec không có TTY nên Ctrl+C chỉ dừng lệnh docker ở máy host, driver trong container vẫn chạy.
# Gắn mã riêng vào lệnh submit để khối finally dừng đúng tiến trình đó (finally vẫn chạy khi nhấn Ctrl+C).
$submitToken = "it4931-submit-$([DateTimeOffset]::UtcNow.ToUnixTimeSeconds())-$PID"
$sparkArgs = @(
    "exec", $Container, "spark-submit",
    "--master", $Master,
    "--deploy-mode", "client",
    "--conf", "spark.it4931.submitToken=$submitToken",
    "--conf", "spark.sql.shuffle.partitions=4",
    "--conf", "spark.sql.adaptive.enabled=true"
)

if ($IncludeKafka -or ($containerScript -like "*spark_streaming_pipeline.py*")) {
    $sparkArgs += @("--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
}

$sparkArgs += $containerScript
if ($ScriptArgs) {
    $sparkArgs += $ScriptArgs
}

Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host "  SUBMIT PYSPARK JOB -> $Master" -ForegroundColor Cyan
Write-Host "  Container : $Container" -ForegroundColor Gray
Write-Host "  Script    : $containerScript" -ForegroundColor Gray
Write-Host "  Args      : $($ScriptArgs -join ' ')" -ForegroundColor Gray
Write-Host "======================================================================" -ForegroundColor Cyan

try {
    & docker @sparkArgs
    if ($LASTEXITCODE -ne 0) {
        throw "spark-submit exited with code $LASTEXITCODE"
    }
} finally {
    & docker exec $Container pkill -f $submitToken 2>$null | Out-Null
}
