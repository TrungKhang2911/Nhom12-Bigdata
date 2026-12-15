param(
    [switch]$Once,
    [switch]$ForceAll
)

$ErrorActionPreference = "Stop"
Write-Host "=== [1/3] Khoi dong Kafka, Zookeeper & MongoDB Local ===" -ForegroundColor Cyan
docker compose up -d zookeeper kafka mongodb

Write-Host "Dang cho Kafka (127.0.0.1:9092) san sang..." -ForegroundColor Yellow
$ready = $false
for ($i = 0; $i -lt 30; $i++) {
    if (Test-NetConnection -ComputerName 127.0.0.1 -Port 9092 -InformationLevel Quiet -WarningAction SilentlyContinue) {
        $ready = $true
        break
    }
    Start-Sleep -Seconds 2
}
if (-not $ready) {
    Write-Host "Canh bao: Kafka khoi dong cham hon 60s, van tiep tuc thu ket noi..." -ForegroundColor Red
} else {
    Start-Sleep -Seconds 3
}

if ($Once) {
    Write-Host "=== [2/3] Quet 1 dot Adaptive Streaming Producer -> Kafka ===" -ForegroundColor Cyan
    $prodArgs = @("-m", "src.streaming.periodic_producer", "--once")
    if ($ForceAll) { $prodArgs += "--force-all" }
    .\.venv\Scripts\python.exe @prodArgs

    Write-Host "=== [3/3] Chay PySpark Structured Streaming (availableNow) -> HDFS & MongoDB ===" -ForegroundColor Cyan
    .\.venv\Scripts\python.exe -m src.processing.spark_streaming_job --once --starting-offsets earliest
} else {
    Write-Host "=== [2/3] Mo cua so nen chay Adaptive Streaming Producer ===" -ForegroundColor Cyan
    Start-Process powershell -ArgumentList "-NoExit", "-Command", ".\.venv\Scripts\python.exe -m src.streaming.periodic_producer"

    Write-Host "=== [3/3] Chay PySpark Structured Streaming Consumer ===" -ForegroundColor Cyan
    .\.venv\Scripts\python.exe -m src.processing.spark_streaming_job
}
