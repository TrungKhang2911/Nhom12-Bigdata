param([double]$Hours = 8, [int]$MaxApps = 250, [double]$TargetGB = 0, [int]$SyncEvery = 5000, [switch]$Fast, [double]$Delay = 1.0, [int[]]$Targets = @(199, 995, 4975, 19900), [int]$Workers = 1, [switch]$Continuous)
$ErrorActionPreference = 'Stop'
$repoDir = $PSScriptRoot
$crawlDir = Join-Path $repoDir 'data/crawled'
$pythonExe = Join-Path (Split-Path $repoDir -Parent) '.venv311/Scripts/python.exe'
if (-not (Test-Path -LiteralPath $pythonExe)) {
    $pythonExe = Join-Path $repoDir '.venv/Scripts/python.exe'
}
if (-not (Test-Path -LiteralPath $pythonExe)) { throw 'Python crawler environment not found.' }
if ($Hours -lt 0 -or $TargetGB -lt 0 -or ($Hours -eq 0 -and $TargetGB -eq 0 -and -not $Continuous) -or $MaxApps -lt 1 -or $SyncEvery -lt 1) { throw 'Provide a valid time/size budget and app/sync limits.' }
New-Item -ItemType Directory -Path $crawlDir -Force | Out-Null
$runPath = Join-Path $crawlDir 'google_play_process.json'
if (Test-Path -LiteralPath $runPath) {
    $previous = Get-Content -Raw -LiteralPath $runPath | ConvertFrom-Json
    $running = Get-Process -Id $previous.pid -ErrorAction SilentlyContinue
    if ($running -and $running.ProcessName -like 'python*' -and $running.StartTime.ToUniversalTime().ToString('o') -eq $previous.process_started_utc) {
        Write-Output "Crawler already running (PID $($previous.pid))."
        exit 0
    }
}
$stopPath = Join-Path $crawlDir 'STOP'
if (Test-Path -LiteralPath $stopPath) { Remove-Item -LiteralPath $stopPath }
$jobArgs = @('-X', 'utf8', '-u', '-m', 'src.ingestion.google_play_local', '--hours', $Hours, '--max-apps', $MaxApps, '--target-gb', $TargetGB, '--sync-every', $SyncEvery, '--delay', $Delay, '--workers', $Workers, '--targets') + @($Targets)
if ($Fast) { $jobArgs += '--fast' }
if ($Continuous) { $jobArgs += '--continuous' }
$workerProcess = Start-Process -FilePath $pythonExe -ArgumentList $jobArgs -WorkingDirectory $repoDir -WindowStyle Hidden -RedirectStandardOutput (Join-Path $crawlDir 'worker_stdout.log') -RedirectStandardError (Join-Path $crawlDir 'worker_stderr.log') -PassThru
$metadata = [ordered]@{pid=$workerProcess.Id; process_started_utc=$workerProcess.StartTime.ToUniversalTime().ToString('o'); hours=$Hours; continuous=[bool]$Continuous; target_gib=$TargetGB; sync_every=$SyncEvery; fast=[bool]$Fast; delay=$Delay; targets=$Targets; workers=$Workers; max_apps=$MaxApps; repo=$repoDir}
$metadata | ConvertTo-Json | Set-Content -LiteralPath $runPath -Encoding UTF8
Write-Output "Google Play crawl started (PID $($workerProcess.Id)); budget $Hours hours (0 = no time limit), target $TargetGB GiB, up to $MaxApps candidate apps."
Write-Output "Data: $crawlDir"
