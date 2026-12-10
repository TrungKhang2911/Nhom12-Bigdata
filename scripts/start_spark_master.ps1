param(
    [string]$MasterHost = "100.84.230.46",
    [int]$Port = 7077,
    [int]$WebUIPort = 8080
)

$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

$env:JAVA_HOME = if (Test-Path "D:\Java\jdk8") { "D:\Java\jdk8" } else { $env:JAVA_HOME }
$env:HADOOP_HOME = if (Test-Path "D:\hadoop-3.3.6") { "D:\hadoop-3.3.6" } else { $env:HADOOP_HOME }
$env:SPARK_HOME = Join-Path $ProjectRoot ".venv\Lib\site-packages\pyspark"
$env:SPARK_LOCAL_IP = $MasterHost
$env:PYSPARK_PYTHON = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON

$SparkClass = Join-Path $env:SPARK_HOME "bin\spark-class.cmd"
if (-not (Test-Path $SparkClass)) {
    Write-Error "Khong tim thay $SparkClass. Hay cai .venv va requirements.txt truoc!"
    exit 1
}

Write-Host ">>> Starting Spark Standalone Master at spark://${MasterHost}:${Port} (Web UI: http://${MasterHost}:${WebUIPort})" -ForegroundColor Cyan
& $SparkClass org.apache.spark.deploy.master.Master --host $MasterHost --port $Port --webui-port $WebUIPort
