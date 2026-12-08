param(
    [int]$SampleLimit = 0,
    [switch]$FullRefresh
)

$ErrorActionPreference = "Stop"
Write-Host "=== [1/4] Khoi dong MongoDB Local (Docker Compose) & Khoi tao Schema ===" -ForegroundColor Cyan
docker compose up -d mongodb
Start-Sleep -Seconds 3
.\.venv\Scripts\python.exe init_mongo.py

Write-Host "=== [2/4] Kiem tra trang thai Hadoop HDFS ===" -ForegroundColor Cyan
$hdfsJson = .\.venv\Scripts\python.exe -m src.ingestion.hdfs_uploader --status | ConvertFrom-Json
if (-not $hdfsJson.online) {
    Write-Host "HDFS chua bat -> Dang khoi dong start-dfs.cmd..." -ForegroundColor Yellow
    & "D:\hadoop-3.3.6\sbin\start-dfs.cmd"
    Start-Sleep -Seconds 8
}

Write-Host "=== [3/4] Day cac file Parquet (data/crawled & data/incoming) len HDFS Bronze ===" -ForegroundColor Cyan
.\.venv\Scripts\python.exe -m src.ingestion.hdfs_uploader --sync-crawled

Write-Host "=== [4/4] Chay PySpark Incremental Batch + NLP SVM -> HDFS Silver/Gold & MongoDB ===" -ForegroundColor Cyan
$sparkArgs = @("-m", "src.processing.spark_batch_job")
if ($SampleLimit -gt 0) {
    $sparkArgs += @("--sample-limit", "$SampleLimit")
}
if ($FullRefresh) {
    $sparkArgs += "--full-refresh"
}
.\.venv\Scripts\python.exe @sparkArgs

Write-Host "`nHoan tat! Mo giao dien Web tai: .\.venv\Scripts\streamlit.exe run src\ui\app.py" -ForegroundColor Green
