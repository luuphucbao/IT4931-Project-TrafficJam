﻿<#
==============================================================================
SCRIPT KHỞI CHẠY KAFKA TRIP PRODUCER PHÁT LUỒNG DỮ LIỆU (Windows PowerShell)
==============================================================================
Trụ cột 1: Hạ tầng & Thu thập Dữ liệu (Lưu Phúc Bảo - Lead | Commit #6)
==============================================================================
#>

param (
    [double]$Rate = 100.0,
    [int]$Limit = 0,
    [double]$LateProb = 0.08,
    [switch]$Loop,
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ProjectRoot = Split-Path -Parent $ScriptDir
$ProducerScript = Join-Path $ProjectRoot "src\01_ingestion_hdfs\kafka_trip_producer.py"

Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host "    KHỞI CHẠY KAFKA PRODUCER PHÁT LUỒNG CHUYẾN ĐI (TRAFFIC STREAM)    " -ForegroundColor Cyan
Write-Host "======================================================================" -ForegroundColor Cyan

Write-Host "[INFO] Cấu hình phát luồng:" -ForegroundColor Yellow
Write-Host "  - Topic: traffic-trip-events" -ForegroundColor White
Write-Host "  - Tốc độ phát: $Rate messages/giây" -ForegroundColor White
$limitStr = if ($Limit -gt 0) { "$Limit messages" } else { "Không giới hạn (đến hết file)" }
Write-Host "  - Giới hạn: $limitStr" -ForegroundColor White
$pct = [math]::Round($LateProb * 100, 1)
Write-Host "  - Xác suất trễ mạng 4G (Watermarking): $pct %" -ForegroundColor White
Write-Host "----------------------------------------------------------------------" -ForegroundColor DarkGray

$argsList = @(
    "--rate", $Rate,
    "--limit", $Limit,
    "--late-prob", $LateProb
)

if ($Loop) {
    $argsList += "--loop"
}

if ($DryRun) {
    $argsList += "--dry-run"
}

python $ProducerScript @argsList
