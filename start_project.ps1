<#
.SYNOPSIS
    Khoi chay tron bo He thong Nhom 12 Big Data (Docker + MongoDB + Kafka + Hadoop HDFS + Adaptive Streaming + Streamlit UI) chi bang 1 lenh.
.EXAMPLE
    .\start_project.ps1                  # Bat full: Docker + HDFS + Streaming + Web UI
    .\start_project.ps1 -NoStreaming     # Chi bat MongoDB + HDFS + Web UI (khong bat Streaming)
    .\start_project.ps1 -WithCrawlerUI   # Bat kem giao dien Crawl du lieu (port 8502)
#>
param(
    [switch]$NoStreaming,
    [switch]$WithCrawlerUI
)

$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $RootDir

$PythonExe = Join-Path $RootDir ".venv\Scripts\python.exe"
$StreamlitExe = Join-Path $RootDir ".venv\Scripts\streamlit.exe"
$PidFile = Join-Path $RootDir ".runtime_pids.json"

function Wait-TcpPort([string]$HostName, [int]$Port, [int]$TimeoutSeconds = 60) {
    $elapsed = 0
    while ($elapsed -lt $TimeoutSeconds) {
        if (Test-NetConnection -ComputerName $HostName -Port $Port -InformationLevel Quiet -WarningAction SilentlyContinue) {
            return $true
        }
        Start-Sleep -Seconds 2
        $elapsed += 2
    }
    return $false
}

function Find-ProjectPythonProcess([string]$Pattern) {
    return Get-CimInstance Win32_Process -Filter "Name='python.exe' OR Name='streamlit.exe'" -ErrorAction SilentlyContinue |
        Where-Object { $_.CommandLine -and $_.CommandLine -match $Pattern }
}

Write-Host "==================================================================" -ForegroundColor Cyan
Write-Host "  NHOM 12 BIG DATA - KHOI DONG TOAN BO HE THONG (1 LENH)" -ForegroundColor Cyan
Write-Host "==================================================================" -ForegroundColor Cyan

# 1. Kiem tra & tu dong mo Docker Desktop neu chua chay, sau do bat MongoDB + Zookeeper + Kafka
Write-Host "`n[1/4] Kiem tra Docker Desktop & khoi dong MongoDB, Zookeeper, Kafka..." -ForegroundColor Yellow
$dockerReady = $false
docker info 2>$null | Out-Null
if ($LASTEXITCODE -eq 0) {
    $dockerReady = $true
} else {
    $dockerExe = "C:\Program Files\Docker\Docker\Docker Desktop.exe"
    if (Test-Path $dockerExe) {
        Write-Host "  -> Docker Desktop chua mo - dang tu dong khoi dong Docker Desktop..." -ForegroundColor Yellow
        Start-Process $dockerExe
        for ($i = 0; $i -lt 45; $i++) {
            Start-Sleep -Seconds 2
            docker info 2>$null | Out-Null
            if ($LASTEXITCODE -eq 0) {
                $dockerReady = $true
                break
            }
        }
    }
}
if (-not $dockerReady) {
    throw "Docker Desktop chua san sang. Hay mo Docker Desktop thu cong, cho icon Docker het xoay roi chay lai .\start_project.ps1!"
}

if ($NoStreaming) {
    docker compose up -d mongodb
} else {
    docker compose up -d zookeeper kafka mongodb
}

Write-Host "  -> Cho MongoDB (127.0.0.1:27017) san sang..."
if (-not (Wait-TcpPort "127.0.0.1" 27017 45)) {
    throw "MongoDB khong san sang sau 45s. Hay kiem tra Docker Desktop!"
}
& $PythonExe init_mongo.py | Out-Null
Write-Host "  [OK] MongoDB Local san sang." -ForegroundColor Green

if (-not $NoStreaming) {
    Write-Host "  -> Cho Kafka (127.0.0.1:9092) san sang..."
    if (Wait-TcpPort "127.0.0.1" 9092 60) {
        Start-Sleep -Seconds 4
        Write-Host "  [OK] Apache Kafka san sang." -ForegroundColor Green
    } else {
        Write-Host "  [Canh bao] Kafka khoi dong cham hon 60s, van tiep tuc..." -ForegroundColor DarkYellow
    }
}

# 2. Khoi dong Hadoop HDFS va cho thoat SafeMode (san sang ghi checkpoint)
Write-Host "`n[2/4] Kiem tra & khoi dong Hadoop HDFS..." -ForegroundColor Yellow
$hdfsStatus = & $PythonExe -m src.ingestion.hdfs_uploader --status | ConvertFrom-Json
if ($hdfsStatus.online -and (-not $hdfsStatus.safemode)) {
    Write-Host "  [OK] HDFS da ONLINE va thoat SafeMode tai $($hdfsStatus.namenode_uri) (Live Nodes: $($hdfsStatus.live_datanodes))." -ForegroundColor Green
} else {
    if (-not $hdfsStatus.online) {
        if (Test-Path "D:\hadoop-3.3.6\sbin\start-dfs.cmd") {
            Write-Host "  -> Dang bat start-dfs.cmd..."
            & "D:\hadoop-3.3.6\sbin\start-dfs.cmd"
        } else {
            Write-Host "  [Canh bao] Khong tim thay D:\hadoop-3.3.6\sbin\start-dfs.cmd." -ForegroundColor DarkYellow
        }
    }
    Write-Host "  -> Dang cho HDFS Online va thoat SafeMode..."
    $okHdfs = $false
    for ($i = 0; $i -lt 30; $i++) {
        Start-Sleep -Seconds 2
        $st = & $PythonExe -m src.ingestion.hdfs_uploader --status | ConvertFrom-Json
        if ($st.online -and (-not $st.safemode)) {
            $hdfsStatus = $st
            $okHdfs = $true
            break
        }
    }
    if ($okHdfs) {
        Write-Host "  [OK] HDFS da ONLINE va san sang ghi tai $($hdfsStatus.namenode_uri) (Live Nodes: $($hdfsStatus.live_datanodes))." -ForegroundColor Green
    } else {
        Write-Host "  [Canh bao] HDFS van dang o SafeMode hoac chua phan hoi sau 60s." -ForegroundColor DarkYellow
    }
}

$pids = @{}

# 3. Khoi dong Adaptive Streaming (Producer + Spark Structured Streaming)
Write-Host "`n[3/4] Khoi dong luong Adaptive Streaming..." -ForegroundColor Yellow
if ($NoStreaming) {
    Write-Host "  -> Bo qua Streaming (da chon -NoStreaming)." -ForegroundColor DarkGray
} else {
    $existingProd = Find-ProjectPythonProcess "src\.streaming\.periodic_producer"
    if ($existingProd) {
        Write-Host "  [OK] Adaptive Producer da dang chay (PID: $($existingProd[0].ProcessId))." -ForegroundColor Green
        $pids["producer"] = [int]$existingProd[0].ProcessId
    } else {
        $pProd = Start-Process powershell -PassThru -ArgumentList @(
            "-NoExit",
            "-Command",
            "`$Host.UI.RawUI.WindowTitle='Nhom12 - Adaptive Producer'; Set-Location '$RootDir'; & '$PythonExe' -m src.streaming.periodic_producer"
        )
        $pids["producer_shell"] = $pProd.Id
        Write-Host "  [OK] Da bat cua so Adaptive Producer (PID shell: $($pProd.Id))." -ForegroundColor Green
    }

    $existingSpark = Find-ProjectPythonProcess "src\.processing\.spark_streaming_job"
    if ($existingSpark) {
        Write-Host "  [OK] Spark Structured Streaming da dang chay (PID: $($existingSpark[0].ProcessId))." -ForegroundColor Green
        $pids["spark_streaming"] = [int]$existingSpark[0].ProcessId
    } else {
        $pSpark = Start-Process powershell -PassThru -ArgumentList @(
            "-NoExit",
            "-Command",
            "`$Host.UI.RawUI.WindowTitle='Nhom12 - Spark Streaming'; Set-Location '$RootDir'; & '$PythonExe' -m src.processing.spark_streaming_job"
        )
        $pids["spark_streaming_shell"] = $pSpark.Id
        Write-Host "  [OK] Da bat cua so Spark Structured Streaming (PID shell: $($pSpark.Id))." -ForegroundColor Green
    }
}

# 4. Khoi dong Giao dien Web Streamlit
Write-Host "`n[4/4] Khoi dong Giao dien Web Streamlit..." -ForegroundColor Yellow
$existingUi = Find-ProjectPythonProcess "src\\ui\\app\.py|src/ui/app\.py"
if ($existingUi) {
    Write-Host "  [OK] Streamlit UI da dang chay tai http://localhost:8501" -ForegroundColor Green
    $pids["streamlit_ui"] = [int]$existingUi[0].ProcessId
} else {
    $pUi = Start-Process powershell -PassThru -ArgumentList @(
        "-NoExit",
        "-Command",
        "`$Host.UI.RawUI.WindowTitle='Nhom12 - Streamlit Web UI'; Set-Location '$RootDir'; & '$StreamlitExe' run src\ui\app.py --server.port 8501"
    )
    $pids["streamlit_ui_shell"] = $pUi.Id
    Write-Host "  [OK] Da bat cua so Streamlit Web UI (PID shell: $($pUi.Id))." -ForegroundColor Green
}

if ($WithCrawlerUI) {
    $pCrawl = Start-Process powershell -PassThru -ArgumentList @(
        "-NoExit",
        "-Command",
        "`$Host.UI.RawUI.WindowTitle='Nhom12 - Crawler UI'; Set-Location '$RootDir'; & '$StreamlitExe' run src\ui\crawler_ui.py --server.port 8502"
    )
    $pids["crawler_ui_shell"] = $pCrawl.Id
    Write-Host "  [OK] Da bat cua so Crawler UI tai http://localhost:8502" -ForegroundColor Green
}

$pids | ConvertTo-Json | Set-Content -Path $PidFile -Encoding UTF8

Write-Host "`n==================================================================" -ForegroundColor Green
Write-Host "  HE THONG DA SAN SANG!" -ForegroundColor Green
Write-Host "  - Web Giam sat & Danh gia App : http://localhost:8501" -ForegroundColor White
if ($WithCrawlerUI) {
    Write-Host "  - Web Crawl du lieu da luong  : http://localhost:8502" -ForegroundColor White
}
Write-Host "  - Hadoop HDFS Web UI          : $($hdfsStatus.web_url)" -ForegroundColor White
Write-Host "  - MongoDB Local               : mongodb://admin:changeme@localhost:27017/?authSource=admin" -ForegroundColor White
Write-Host "  - De tat an toan toan bo      : .\stop_project.ps1" -ForegroundColor Yellow
Write-Host "==================================================================" -ForegroundColor Green

