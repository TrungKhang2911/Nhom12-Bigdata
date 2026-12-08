$ErrorActionPreference = 'Stop'
$repoPath = $PSScriptRoot
$runtimePath = Join-Path $repoPath '.runtime'
New-Item -ItemType Directory -Path $runtimePath -Force | Out-Null
$uiMetaPath = Join-Path $runtimePath 'crawl_stats_process.json'
$entryPath = Join-Path $repoPath 'src/ui/crawl_stats_app.py'
$pythonPath = Join-Path (Split-Path $repoPath -Parent) '.venv311/Scripts/python.exe'
$url = 'http://127.0.0.1:8502/'
$existing = $null
if (Test-Path -LiteralPath $uiMetaPath) {
    $previousUi = Get-Content -Raw -Encoding UTF8 -LiteralPath $uiMetaPath | ConvertFrom-Json
    $existing = Get-Process -Id $previousUi.pid -ErrorAction SilentlyContinue
    if ($existing -and $existing.StartTime.ToUniversalTime().ToString('o') -ne $previousUi.process_started_utc) { $existing = $null }
}
if (-not $existing) {
    $argsForUi = @('-X','utf8','-m','streamlit','run',('"'+$entryPath+'"'),'--server.port','8502','--server.address','127.0.0.1','--server.headless','true','--browser.gatherUsageStats','false')
    $uiWorker = Start-Process -FilePath $pythonPath -ArgumentList $argsForUi -WorkingDirectory $repoPath -WindowStyle Hidden -RedirectStandardOutput (Join-Path $runtimePath 'crawl_stats_stdout.log') -RedirectStandardError (Join-Path $runtimePath 'crawl_stats_stderr.log') -PassThru
    [ordered]@{pid=$uiWorker.Id; process_started_utc=$uiWorker.StartTime.ToUniversalTime().ToString('o'); script=$entryPath; url=$url} | ConvertTo-Json | Set-Content -LiteralPath $uiMetaPath -Encoding UTF8
}
$uiReady = $false
for ($attempt = 0; $attempt -lt 20; $attempt++) {
    try {
        $health = Invoke-WebRequest -Uri ($url + '_stcore/health') -UseBasicParsing -TimeoutSec 2
        if ($health.StatusCode -eq 200) { $uiReady = $true; break }
    } catch { Start-Sleep -Milliseconds 500 }
}
if (-not $uiReady) { throw 'Statistics UI not ready; inspect .runtime/crawl_stats_stderr.log.' }
Start-Process $url
Write-Output "Crawl-data statistics: $url"
