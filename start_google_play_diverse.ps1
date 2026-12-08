param(
    [double]$Hours = 8,
    [int]$Workers = 3,
    [int]$MaxApps = 0,
    [int]$PagesPerTurn = 10,
    [int]$SyncEvery = 100000,
    [double]$Delay = 0.5,
    [ValidateSet('son', 'teammate')][string]$Worker = 'son',
    [string]$AssignmentsFile = '',
    [string]$QueriesFile = '',
    [string]$OutputDir = '',
    [switch]$NoWatchdog
)
$ErrorActionPreference = 'Stop'
$repoDir = $PSScriptRoot
if (-not $OutputDir) { $OutputDir = Join-Path $repoDir 'data/crawled' }
$crawlDir = [System.IO.Path]::GetFullPath($OutputDir)
if (-not $AssignmentsFile) { $AssignmentsFile = Join-Path $repoDir 'data/handoff/google-play-diverse-2026-12-06/assignments.json' }
$AssignmentsFile = (Resolve-Path -LiteralPath $AssignmentsFile).Path
if ($QueriesFile) { $QueriesFile = (Resolve-Path -LiteralPath $QueriesFile).Path }
$pythonExe = Join-Path (Split-Path $repoDir -Parent) '.venv311/Scripts/python.exe'
if (-not (Test-Path -LiteralPath $pythonExe)) { $pythonExe = Join-Path $repoDir '.venv/Scripts/python.exe' }
if (-not (Test-Path -LiteralPath $pythonExe)) { throw 'Python crawler environment not found.' }
if ([double]::IsNaN($Hours) -or [double]::IsInfinity($Hours) -or $Hours -lt 0 -or $MaxApps -lt 0 -or $PagesPerTurn -lt 1 -or $SyncEvery -lt 1 -or $Workers -lt 1 -or $Workers -gt 8 -or [double]::IsNaN($Delay) -or [double]::IsInfinity($Delay) -or $Delay -lt 0.2) {
    throw 'Invalid time, app capacity, scheduling slice, sync, delay or worker count.'
}
New-Item -ItemType Directory -Path $crawlDir -Force | Out-Null
$runPath = Join-Path $crawlDir 'google_play_process.json'
if (Test-Path -LiteralPath $runPath) {
    $previous = Get-Content -Raw -LiteralPath $runPath | ConvertFrom-Json
    $running = Get-Process -Id $previous.pid -ErrorAction SilentlyContinue
    if ($running -and $running.ProcessName -like 'python*' -and $running.StartTime.ToUniversalTime().ToString('o') -eq $previous.process_started_utc) {
        throw "Crawler already running (PID $($previous.pid)). Stop it safely before switching modes."
    }
}
$stopPath = Join-Path $crawlDir 'STOP'
if (Test-Path -LiteralPath $stopPath) { Remove-Item -LiteralPath $stopPath }
$runnerModule = if ($NoWatchdog) { 'src.ingestion.google_play_diverse' } else { 'src.ingestion.google_play_supervisor' }
$jobArgs = @('-X', 'utf8', '-B', '-u', '-m', $runnerModule,
    '--hours', $Hours, '--workers', $Workers, '--max-apps', $MaxApps,
    '--pages-per-turn', $PagesPerTurn, '--sync-every', $SyncEvery, '--delay', $Delay,
    '--worker', $Worker, '--assignments-file', ('"' + $AssignmentsFile + '"'),
    '--output-dir', ('"' + $crawlDir + '"'))
if ($QueriesFile) { $jobArgs += @('--queries-file', ('"' + $QueriesFile + '"')) }
$workerProcess = Start-Process -FilePath $pythonExe -ArgumentList $jobArgs -WorkingDirectory $repoDir -WindowStyle Hidden -RedirectStandardOutput (Join-Path $crawlDir 'worker_stdout.log') -RedirectStandardError (Join-Path $crawlDir 'worker_stderr.log') -PassThru
$metadata = [ordered]@{
    pid=$workerProcess.Id; process_started_utc=$workerProcess.StartTime.ToUniversalTime().ToString('o')
    mode='diverse'; watchdog=(-not [bool]$NoWatchdog); hours=$Hours; continuous=($Hours -eq 0); target_gib=0
    sync_every=$SyncEvery; fast=$true; delay=$Delay; workers=$Workers; max_apps=$MaxApps
    pages_per_turn=$PagesPerTurn; per_app_review_limit=$null; worker=$Worker
    assignments_file=$AssignmentsFile; queries_file=$QueriesFile; repo=$repoDir
}
$metadata | ConvertTo-Json | Set-Content -LiteralPath $runPath -Encoding UTF8
Write-Output "Diverse Google Play crawl started (PID $($workerProcess.Id), worker $Worker)."
Write-Output "Search runs alongside $Workers review workers. No per-app review limit; 0 app capacity means no fixed capacity."
Write-Output "Data: $crawlDir"

Write-Output "Crash recovery watchdog enabled: $(-not [bool]$NoWatchdog). Intentional STOP is respected."
