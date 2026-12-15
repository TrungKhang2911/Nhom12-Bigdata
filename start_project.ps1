<#
.SYNOPSIS
    Khoi chay tron bo He thong Nhom 12 Big Data (Docker + HDFS + Spark + Streaming + FastAPI Server + Streamlit UI) chi bang 1 lenh.
.EXAMPLE
    .\start_project.ps1                       # Bat full 1 may: MongoDB + Kafka + HDFS + Streaming + FastAPI (:8000) + Streamlit (:8501)
    .\start_project.ps1 -MongoOnly            # Sieu nhe 1 may: CHI bat MongoDB + FastAPI (:8000) + Streamlit (:8501) (khong bat HDFS/Kafka/Streaming)
    .\start_project.ps1 -MongoOnly -WithTunnel# Sieu nhe 1 may + Cloudflare HTTPS Tunnel cho Frontend Vercel
    .\start_project.ps1 -Cluster              # Bat full Cum 4 tang May 1: MongoDB rs0 + Kafka KRaft + HDFS + Spark Master/Worker + FastAPI + Streamlit
    .\start_project.ps1 -Cluster -WithTunnel  # Bat full Cum 4 tang + Cloudflare HTTPS Tunnel cho Frontend Vercel
    .\start_project.ps1 -NoStreaming          # Bo qua luong Streaming
    .\start_project.ps1 -NoApi                # Bo qua FastAPI Server (:8000)
    .\start_project.ps1 -WithCrawlerUI        # Bat kem giao dien Crawl du lieu (port 8502)
#>
param(
    [switch]$Cluster,
    [switch]$MongoOnly,
    [switch]$NoStreaming,
    [switch]$NoApi,
    [switch]$WithTunnel,
    [switch]$WithCrawlerUI
)

if ($MongoOnly) {
    $NoStreaming = $true
}

$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $RootDir

# Tu dong chuyen MONGO_URI & KAFKA_BOOTSTRAP_SERVERS theo che do (khong can sua tay file .env!)
if ($Cluster) {
    $env:MONGO_URI = "mongodb://admin:changeme@100.84.230.46:27017,100.65.251.16:27017,100.94.158.70:27017/?authSource=admin&replicaSet=rs0&readPreference=primaryPreferred"
    $env:KAFKA_BOOTSTRAP_SERVERS = "100.84.230.46:9092,100.65.251.16:9092,100.94.158.70:9092"
} else {
    $env:MONGO_URI = "mongodb://admin:changeme@localhost:27017/?authSource=admin"
    $env:KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:9092"
}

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

function Find-ProjectProcess([string]$Pattern) {
    return Get-CimInstance Win32_Process -Filter "Name='python.exe' OR Name='streamlit.exe' OR Name='cloudflared.exe' OR Name='java.exe'" -ErrorAction SilentlyContinue |
        Where-Object { $_.CommandLine -and $_.CommandLine -match $Pattern }
}

$modeLabel = if ($Cluster) { "CHE DO CUM 4 TANG (3 MAY TAILSCALE)" } elseif ($MongoOnly) { "CHE DO SIEU NHE 1 MAY (CHI MONGODB + API + WEB)" } else { "CHE DO 1 MAY DOC LAP" }
Write-Host "==================================================================" -ForegroundColor Cyan
Write-Host "  NHOM 12 BIG DATA - KHOI DONG TOAN BO HE THONG ($modeLabel)" -ForegroundColor Cyan
Write-Host "==================================================================" -ForegroundColor Cyan

# 1. Kiem tra & tu dong mo Docker Desktop neu chua chay, sau do bat MongoDB + Kafka
Write-Host "`n[1/5] Kiem tra Docker Desktop & khoi dong MongoDB, Kafka..." -ForegroundColor Yellow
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

$prevEap = $ErrorActionPreference
$ErrorActionPreference = "Continue"
if ($Cluster) {
    Write-Host "  -> Khoi dong MongoDB Replica Set (rs0) + Kafka KRaft (Node 1)..." -ForegroundColor Cyan
    & powershell -ExecutionPolicy Bypass -File (Join-Path $RootDir "scripts\start_cluster_docker.ps1")
    $dockerExit = $LASTEXITCODE
} else {
    docker stop nhom12-mongo-rs nhom12-kafka-rs 2>$null | Out-Null
    if ($NoStreaming) {
        docker compose up -d mongodb
    } else {
        docker compose up -d zookeeper kafka mongodb
    }
    $dockerExit = $LASTEXITCODE
}
$ErrorActionPreference = $prevEap
if ($dockerExit -ne 0) {
    throw "Khoi dong Docker Compose that bai (exit code $dockerExit)!"
}

Write-Host "  -> Cho MongoDB (127.0.0.1:27017) san sang..."
if (-not (Wait-TcpPort "127.0.0.1" 27017 45)) {
    throw "MongoDB khong san sang sau 45s. Hay kiem tra Docker Desktop!"
}
if (-not $Cluster) {
    & $PythonExe init_mongo.py | Out-Null
    Write-Host "  [OK] MongoDB Local san sang." -ForegroundColor Green
} else {
    Write-Host "  [OK] MongoDB Replica Set (rs0) Node 1 da mo (cho it nhat 2/3 may de co Primary)." -ForegroundColor Green
}

if (-not $NoStreaming) {
    Write-Host "  -> Cho Kafka (9092) san sang..."
    if (Wait-TcpPort "127.0.0.1" 9092 60) {
        Start-Sleep -Seconds 3
        Write-Host "  [OK] Apache Kafka san sang." -ForegroundColor Green
    } else {
        Write-Host "  [Canh bao] Kafka khoi dong cham hon 60s, van tiep tuc..." -ForegroundColor DarkYellow
    }
}

# 2. Khoi dong Hadoop HDFS va cho thoat SafeMode (bo qua neu chon -MongoOnly)
$hdfsStatus = [pscustomobject]@{ online = $false; web_url = "(khong bat trong che do -MongoOnly)" }
if ($MongoOnly) {
    Write-Host "`n[2/5] Bo qua Hadoop HDFS (da chon -MongoOnly)." -ForegroundColor DarkGray
} else {
    Write-Host "`n[2/5] Kiem tra & khoi dong Hadoop HDFS..." -ForegroundColor Yellow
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
}

$pids = @{}

# 3. Neu che do -Cluster: bat Spark Standalone Master + Worker 1
if ($Cluster) {
    Write-Host "`n[3/5] Khoi dong Spark Standalone Master & Worker 1..." -ForegroundColor Yellow
    $existingMaster = Find-ProjectProcess "org\.apache\.spark\.deploy\.master\.Master"
    if ($existingMaster) {
        Write-Host "  [OK] Spark Master da dang chay (PID: $($existingMaster[0].ProcessId))." -ForegroundColor Green
    } else {
        $pMaster = Start-Process powershell -PassThru -ArgumentList @(
            "-NoExit",
            "-ExecutionPolicy", "Bypass",
            "-Command",
            "`$Host.UI.RawUI.WindowTitle='Nhom12 - Spark Master (:8080)'; Set-Location '$RootDir'; & '.\scripts\start_spark_master.ps1'"
        )
        $pids["spark_master_shell"] = $pMaster.Id
        Write-Host "  [OK] Da bat cua so Spark Master (PID shell: $($pMaster.Id))." -ForegroundColor Green
        Start-Sleep -Seconds 4
    }

    $existingWorker = Find-ProjectProcess "org\.apache\.spark\.deploy\.worker\.Worker"
    if ($existingWorker) {
        Write-Host "  [OK] Spark Worker 1 da dang chay (PID: $($existingWorker[0].ProcessId))." -ForegroundColor Green
    } else {
        $pWorker = Start-Process powershell -PassThru -ArgumentList @(
            "-NoExit",
            "-ExecutionPolicy", "Bypass",
            "-Command",
            "`$Host.UI.RawUI.WindowTitle='Nhom12 - Spark Worker 1'; Set-Location '$RootDir'; & '.\scripts\start_spark_worker.ps1'"
        )
        $pids["spark_worker_shell"] = $pWorker.Id
        Write-Host "  [OK] Da bat cua so Spark Worker 1 (PID shell: $($pWorker.Id))." -ForegroundColor Green
    }
} else {
    Write-Host "`n[3/5] Bo qua Spark Standalone Master/Worker (chay local[4]; dung -Cluster de bat cum 3 may)." -ForegroundColor DarkGray
}

# 4. Khoi dong Adaptive Streaming (Producer + Spark Structured Streaming)
Write-Host "`n[4/5] Khoi dong luong Adaptive Streaming..." -ForegroundColor Yellow
if ($NoStreaming) {
    Write-Host "  -> Bo qua Streaming (da chon -NoStreaming)." -ForegroundColor DarkGray
} else {
    $existingProd = Find-ProjectProcess "src\.streaming\.periodic_producer"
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

    $existingSpark = Find-ProjectProcess "src\.processing\.spark_streaming_job"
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

# 5. Khoi dong FastAPI REST Server (:8000), Cloudflare Tunnel (neu chon) & Giao dien Web Streamlit (:8501)
Write-Host "`n[5/5] Khoi dong FastAPI Server (:8000) & Giao dien Web Streamlit (:8501)..." -ForegroundColor Yellow

if (-not $NoApi) {
    $existingApi = Find-ProjectProcess "src\.api\.server"
    if ($existingApi) {
        Write-Host "  [OK] FastAPI Server da dang chay tai http://localhost:8000" -ForegroundColor Green
        $pids["fastapi"] = [int]$existingApi[0].ProcessId
    } else {
        $pApi = Start-Process powershell -PassThru -ArgumentList @(
            "-NoExit",
            "-Command",
            "`$Host.UI.RawUI.WindowTitle='Nhom12 - FastAPI Server (:8000)'; Set-Location '$RootDir'; & '$PythonExe' -m src.api.server --host 0.0.0.0 --port 8000"
        )
        $pids["fastapi_shell"] = $pApi.Id
        Write-Host "  [OK] Da bat cua so FastAPI Server tai http://localhost:8000 (PID shell: $($pApi.Id))." -ForegroundColor Green
    }
} else {
    Write-Host "  -> Bo qua FastAPI Server (da chon -NoApi)." -ForegroundColor DarkGray
}

if ($WithTunnel) {
    $existingTunnel = Find-ProjectProcess "cloudflared.*--url.*8000"
    if ($existingTunnel) {
        Write-Host "  [OK] Cloudflare Tunnel da dang chay (PID: $($existingTunnel[0].ProcessId))." -ForegroundColor Green
    } else {
        $pTunnel = Start-Process powershell -PassThru -ArgumentList @(
            "-NoExit",
            "-Command",
            "`$Host.UI.RawUI.WindowTitle='Nhom12 - Cloudflare HTTPS Tunnel'; cloudflared tunnel --url http://localhost:8000"
        )
        $pids["cloudflare_tunnel_shell"] = $pTunnel.Id
        Write-Host "  [OK] Da bat cua so Cloudflare HTTPS Tunnel (xem link https://...trycloudflare.com trong cua so moi)." -ForegroundColor Green
    }
}

$existingUi = Find-ProjectProcess "src\\ui\\app\.py|src/ui/app\.py"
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
if (-not $NoApi) {
    Write-Host "  - FastAPI REST Server         : http://localhost:8000/docs" -ForegroundColor White
}
if ($WithCrawlerUI) {
    Write-Host "  - Web Crawl du lieu da luong  : http://localhost:8502" -ForegroundColor White
}
if ($Cluster) {
    Write-Host "  - Spark Standalone Master UI  : http://100.84.230.46:8080" -ForegroundColor White
}
Write-Host "  - Hadoop HDFS Web UI          : $($hdfsStatus.web_url)" -ForegroundColor White
Write-Host "  - De tat an toan toan bo      : .\stop_project.ps1" -ForegroundColor Yellow
Write-Host "==================================================================" -ForegroundColor Green
