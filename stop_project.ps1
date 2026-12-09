<#
.SYNOPSIS
    Tat toan bo He thong Nhom 12 Big Data mot cach an toan chi bang 1 lenh (GIU NGUYEN 100% du lieu HDFS & MongoDB).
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

# 1. Tat cac tien trinh ung dung (Streamlit, Adaptive Producer, Spark Streaming)
Write-Host "`n[1/3] Dang dung Streamlit UI, Adaptive Producer va Spark Streaming..." -ForegroundColor Yellow
$appProcs = Get-CimInstance Win32_Process -Filter "Name='python.exe' OR Name='streamlit.exe'" -ErrorAction SilentlyContinue |
    Where-Object {
        $_.CommandLine -and (
            $_.CommandLine -match "src\.streaming\.periodic_producer" -or
            $_.CommandLine -match "src\.processing\.spark_streaming_job" -or
            $_.CommandLine -match "src[\\/]ui[\\/]app\.py" -or
            $_.CommandLine -match "src[\\/]ui[\\/]crawler_ui\.py"
        )
    }

foreach ($proc in $appProcs) {
    Write-Host "  -> Dung PID $($proc.ProcessId)..."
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
Write-Host "  [OK] Da dung xong cac tien trinh ung dung." -ForegroundColor Green

# 2. Tat Hadoop HDFS an toan (luu metadata & giu nguyen du lieu)
Write-Host "`n[2/3] Dang tat Hadoop HDFS an toan (NameNode & DataNode)..." -ForegroundColor Yellow
if (Test-Path "D:\hadoop-3.3.6\sbin\stop-dfs.cmd") {
    & "D:\hadoop-3.3.6\sbin\stop-dfs.cmd" 2>$null | Out-Null
    Start-Sleep -Seconds 2
}

# Kiem tra neu NameNode / DataNode / SparkSubmit van con chay ngam thi dung sach
$hadoopJava = Get-CimInstance Win32_Process -Filter "Name='java.exe'" -ErrorAction SilentlyContinue |
    Where-Object {
        $_.CommandLine -and (
            $_.CommandLine -match "org\.apache\.hadoop\.hdfs\.server\.namenode\.NameNode" -or
            $_.CommandLine -match "org\.apache\.hadoop\.hdfs\.server\.datanode\.DataNode" -or
            $_.CommandLine -match "org\.apache\.spark\.deploy\.SparkSubmit"
        )
    }

foreach ($jproc in $hadoopJava) {
    Write-Host "  -> Dung tien trinh Hadoop/Spark PID $($jproc.ProcessId)..."
    Stop-Process -Id $jproc.ProcessId -ErrorAction SilentlyContinue
}
Start-Sleep -Seconds 2
Write-Host "  [OK] Da tat Hadoop HDFS (giu nguyen NameNode & toan bo block tren o D:)." -ForegroundColor Green

# 3. Tat Docker Compose (KHONG dung -v de giu nguyen 100% volume MongoDB & Kafka)
Write-Host "`n[3/3] Dang tat Docker Compose (MongoDB, Kafka, Zookeeper)..." -ForegroundColor Yellow
docker compose stop
Write-Host "  [OK] Da tat Docker (du lieu volume duoc giu nguyen 100%)." -ForegroundColor Green

# Kiem tra lai bang jps
Write-Host "`nKiem tra lai tien trinh Java (jps):" -ForegroundColor DarkGray
if (Test-Path "D:\Java\jdk8\bin\jps.exe") {
    & "D:\Java\jdk8\bin\jps.exe" -l
}

Write-Host "`n==================================================================" -ForegroundColor Green
Write-Host "  DA TAT AN TOAN TOAN BO HE THONG!" -ForegroundColor Green
Write-Host "  Lan sau chi can go lai: .\start_project.ps1" -ForegroundColor Yellow
Write-Host "==================================================================" -ForegroundColor Green
