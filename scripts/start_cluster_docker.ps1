param(
    [int]$NodeId = 0,
    [string]$NodeIp = ""
)

$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

if (-not $NodeIp) {
    $NodeIp = (tailscale ip -4 2>$null | Select-Object -First 1).Trim()
    if (-not $NodeIp) {
        Write-Error "Khong tu dong lay duoc IP Tailscale. Hay bat Tailscale hoac truyen -NodeIp <IP>."
        exit 1
    }
}

if ($NodeId -eq 0) {
    switch ($NodeIp) {
        "100.84.230.46" { $NodeId = 1 }
        "100.65.251.16" { $NodeId = 2 }
        "100.94.158.70" { $NodeId = 3 }
        default {
            Write-Error "IP $NodeIp chua co trong bang anh xa NODE_ID. Hay truyen -NodeId 1/2/3."
            exit 1
        }
    }
}

$KeyFile = Join-Path $ProjectRoot "mongo-keyfile"
if (-not (Test-Path $KeyFile)) {
    Write-Error "Thieu file 'mongo-keyfile' o thu muc goc du an! Hay copy file mongo-keyfile tu May 1 dat vao $ProjectRoot truoc khi chay."
    exit 1
}

$env:NODE_ID = "$NodeId"
$env:NODE_IP = $NodeIp

Write-Host ">>> Dung cac container don-may (neu dang chay, GIU NGUYEN volume du lieu)..." -ForegroundColor Yellow
docker compose stop mongodb kafka zookeeper 2>$null | Out-Null

$ComposeArgs = @("-f", "docker-compose.cluster.yml")
if ($NodeId -eq 1) {
    $ComposeArgs += @("-f", "docker-compose.cluster.node1.yml")
    Write-Host ">>> May 1: Giu nguyen du lieu MongoDB cu tu volume 'nhom12-bigdata_mongo_data'." -ForegroundColor Cyan
}

Write-Host ">>> Khoi dong MongoDB Replica Set (rs0) + Kafka KRaft Broker (NODE_ID=$NodeId, NODE_IP=$NodeIp)..." -ForegroundColor Green
docker compose @ComposeArgs up -d
if ($LASTEXITCODE -ne 0) {
    Write-Error "Khoi dong Docker cluster that bai!"
    exit $LASTEXITCODE
}

docker ps --filter "name=nhom12-.*-rs" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
