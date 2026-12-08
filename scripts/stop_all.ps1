$ErrorActionPreference = "Continue"

Write-Host "=== [1/2] Tat Hadoop HDFS an toan (giu nguyen NameNode & du lieu) ===" -ForegroundColor Cyan
if (Test-Path "D:\hadoop-3.3.6\sbin\stop-dfs.cmd") {
    & "D:\hadoop-3.3.6\sbin\stop-dfs.cmd"
}

Write-Host "=== [2/2] Tat Docker Compose (MongoDB, Kafka, Zookeeper - giu nguyen volume) ===" -ForegroundColor Cyan
docker compose stop

Write-Host "`nKiem tra tien trinh Java con lai (jps):" -ForegroundColor Yellow
if (Test-Path "D:\Java\jdk8\bin\jps.exe") {
    & "D:\Java\jdk8\bin\jps.exe" -l
}
Write-Host "`nDa tat an toan toan bo ha tang! (Luu y: Neu cua so Streamlit/Streaming van mo, bam Ctrl+C o cua so do)." -ForegroundColor Green
