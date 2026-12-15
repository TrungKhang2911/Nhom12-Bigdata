<#
.SYNOPSIS
    Tat an toan TOAN BO He thong Nhom 12 Big Data (FastAPI, Cloudflare Tunnel, Streamlit, Streaming, Spark Master/Worker, Docker Cluster/Single, Hadoop HDFS) chi bang 1 lenh - GIU NGUYEN 100% du lieu.
.EXAMPLE
    .\stop_project.ps1
#>
$ErrorActionPreference = "Continue"
$RootDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $RootDir
$PidFile = Join-Path $RootDir ".runtime_pids.json"

Write-Host "==================================================================" -ForegroundColor Cyan
Write-Host "  NHOM 12 BIG DATA - TAT AN TOAN TOAN BO HE THONG (1 LENH)" -ForegroundColor Cyan
Write-Host "==================================================================" -ForegroundColor Cyan

# 1. Tat cac tien trinh ung dung (FastAPI, Cloudflare Tunnel, Streamlit, Adaptive Producer, Spark Streaming)
Write-Host "`n[1/4] Dang dung FastAPI (:8000), Cloudflare Tunnel, Streamlit (:8501) va Streaming..." -ForegroundColor Yellow
$appProcs = Get-CimInstance Win32_Process -Filter "Name='python.exe' OR Name='streamlit.exe' OR Name='cloudflared.exe'" -ErrorAction SilentlyContinue |
    Where-Object {
        $_.CommandLine -and (
            $_.CommandLine -match "src\.api\.server" -or
            $_.CommandLine -match "cloudflared.*--url" -or
            $_.CommandLine -match "src\.streaming\.periodic_producer" -or
            $_.CommandLine -match "src\.processing\.spark_streaming_job" -or
            $_.CommandLine -match "src[\\/]ui[\\/]app\.py" -or
            $_.CommandLine -match "src[\\/]ui[\\/]crawler_ui\.py"
        )
    }

foreach ($proc in $appProcs) {
    Write-Host "  -> Dung PID $($proc.ProcessId) ($($proc.Name))..."
    taskkill /PID $proc.ProcessId /T /F 2>$null | Out-Null
}

# Dong luon cac cua so PowerShell da mo boi start_project.ps1 (neu con)
if (Test-Path $PidFile) {
    try {
        $saved = Get-Content $PidFile -Raw | ConvertFrom-Json
        foreach ($prop in $saved.PSObject.Properties) {
            $procId = [int]$prop.Value
            if ($procId -gt 0 -and (Get-Process -Id $procId -ErrorAction SilentlyContinue)) {
                taskkill /PID $procId /T /F 2>$null | Out-Null
            }
        }
    } catch {}
    Remove-Item -Force $PidFile -ErrorAction SilentlyContinue
}
Write-Host "  [OK] Da dung xong Web, FastAPI, Tunnel va Streaming." -ForegroundColor Green

# 2. Tat Spark Standalone Master / Worker / SparkSubmit (neu dang chay)
Write-Host "`n[2/4] Dang dung Spark Standalone (Master & Worker)..." -ForegroundColor Yellow
$sparkJava = Get-CimInstance Win32_Process -Filter "Name='java.exe'" -ErrorAction SilentlyContinue |
    Where-Object {
        $_.CommandLine -and (
            $_.CommandLine -match "org\.apache\.spark\.deploy\.master\.Master" -or
            $_.CommandLine -match "org\.apache\.spark\.deploy\.worker\.Worker" -or
            $_.CommandLine -match "org\.apache\.spark\.deploy\.SparkSubmit"
        )
    }
foreach ($sproc in $sparkJava) {
    Write-Host "  -> Dung Spark PID $($sproc.ProcessId)..."
    Stop-Process -Id $sproc.ProcessId -Force -ErrorAction SilentlyContinue
}
Write-Host "  [OK] Da dung xong Spark." -ForegroundColor Green

# 3. Tat Docker Compose (ca che do Cum 3 may lan che do Don may - KHONG dung -v!)
Write-Host "`n[3/4] Dang tat Docker (MongoDB rs0 / Kafka KRaft / Zookeeper - GIU NGUYEN volume)..." -ForegroundColor Yellow
if (Test-Path "docker-compose.cluster.yml") {
    docker compose -f docker-compose.cluster.yml stop 2>$null | Out-Null
}
docker compose stop 2>$null | Out-Null
Write-Host "  [OK] Da dung toan bo container Docker (volume du lieu giu nguyen 100%)." -ForegroundColor Green

# 4. Tat Hadoop HDFS sau cung (luu metadata & giu nguyen du lieu)
Write-Host "`n[4/4] Dang tat Hadoop HDFS an toan (NameNode & DataNode)..." -ForegroundColor Yellow
if (Test-Path "D:\hadoop-3.3.6\sbin\stop-dfs.cmd") {
    & "D:\hadoop-3.3.6\sbin\stop-dfs.cmd" 2>$null | Out-Null
    Start-Sleep -Seconds 2
}

$hadoopJava = Get-CimInstance Win32_Process -Filter "Name='java.exe'" -ErrorAction SilentlyContinue |
    Where-Object {
        $_.CommandLine -and (
            $_.CommandLine -match "org\.apache\.hadoop\.hdfs\.server\.namenode\.NameNode" -or
            $_.CommandLine -match "org\.apache\.hadoop\.hdfs\.server\.datanode\.DataNode"
        )
    }
foreach ($jproc in $hadoopJava) {
    Write-Host "  -> Dung tien trinh Hadoop PID $($jproc.ProcessId)..."
    Stop-Process -Id $jproc.ProcessId -Force -ErrorAction SilentlyContinue
}
Start-Sleep -Seconds 2
Write-Host "  [OK] Da tat Hadoop HDFS (giu nguyen NameNode & toan bo block)." -ForegroundColor Green

Write-Host "`n==================================================================" -ForegroundColor Green
Write-Host "  DA TAT AN TOAN TOAN BO HE THONG!" -ForegroundColor Green
Write-Host "  - Bat lai 1 may   : .\start_project.ps1" -ForegroundColor Yellow
Write-Host "  - Bat lai cum 3M  : .\start_project.ps1 -Cluster -WithTunnel" -ForegroundColor Yellow
Write-Host "==================================================================" -ForegroundColor Green
