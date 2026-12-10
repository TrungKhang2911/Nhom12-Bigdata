param(
    [string]$MasterUrl = "spark://100.84.230.46:7077",
    [string]$WorkerHost = "",
    [int]$Cores = 4,
    [string]$Memory = "4g",
    [int]$WebUIPort = 8081
)

$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

if (-not $WorkerHost) {
    $WorkerHost = (tailscale ip -4 2>$null | Select-Object -First 1).Trim()
    if (-not $WorkerHost) {
        Write-Error "Khong tu dong lay duoc IP Tailscale. Hay truyen tham so -WorkerHost <IP_TAILSCALE>."
        exit 1
    }
}

$env:JAVA_HOME = if (Test-Path "D:\Java\jdk8") { "D:\Java\jdk8" } else { $env:JAVA_HOME }
$env:HADOOP_HOME = if (Test-Path "D:\hadoop-3.3.6") { "D:\hadoop-3.3.6" } else { $env:HADOOP_HOME }
$env:SPARK_HOME = Join-Path $ProjectRoot ".venv\Lib\site-packages\pyspark"
$env:SPARK_LOCAL_IP = $WorkerHost
$env:PYSPARK_PYTHON = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON

$SparkClass = Join-Path $env:SPARK_HOME "bin\spark-class.cmd"
if (-not (Test-Path $SparkClass)) {
    Write-Error "Khong tim thay $SparkClass. Hay cai .venv va requirements.txt truoc!"
    exit 1
}

Write-Host ">>> Starting Spark Worker on ${WorkerHost} -> ${MasterUrl} (${Cores} cores, ${Memory} RAM, UI :${WebUIPort})" -ForegroundColor Green
& $SparkClass org.apache.spark.deploy.worker.Worker $MasterUrl --host $WorkerHost --cores $Cores --memory $Memory --webui-port $WebUIPort
