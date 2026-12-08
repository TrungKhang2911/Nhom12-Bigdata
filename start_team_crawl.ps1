param(
    [Parameter(Mandatory = $true)][int]$Member,
    [Parameter(Mandatory = $true)][int]$TotalMembers,
    [double]$Hours = 0,
    [int]$Workers = 6,
    [int]$PagesPerTurn = 100,
    [int]$SyncEvery = 200000,
    [double]$Delay = 0.25,
    [string]$OutputDir = '',
    [switch]$NoWatchdog
)
$ErrorActionPreference = 'Stop'
$repoDir = $PSScriptRoot
if ($TotalMembers -lt 1 -or $Member -lt 1 -or $Member -gt $TotalMembers) {
    throw "Tham so khong hop le: Member ($Member) phai nam trong khoang 1..TotalMembers ($TotalMembers)."
}
if ([double]::IsNaN($Hours) -or [double]::IsInfinity($Hours) -or $Hours -lt 0 -or $Workers -lt 1 -or $Workers -gt 8 -or $Delay -lt 0.2 -or $PagesPerTurn -lt 1 -or $SyncEvery -lt 1) {
    throw 'Invalid hours, workers (1..8), delay (>=0.2), pages-per-turn, or sync-every.'
}

if (-not $OutputDir) { $OutputDir = Join-Path $repoDir 'data/crawled' }
$crawlDir = [System.IO.Path]::GetFullPath($OutputDir)
$assignmentsPath = Join-Path $repoDir 'config/google_play_assignments.json'
if (-not (Test-Path -LiteralPath $assignmentsPath)) {
    $assignmentsPath = Join-Path $repoDir 'data/handoff/google-play-diverse-2026-12-06/assignments.json'
}
$assignmentsFile = (Resolve-Path -LiteralPath $assignmentsPath).Path
$seedsFile = (Resolve-Path -LiteralPath (Join-Path $repoDir 'config/teammate_mega_seeds.txt')).Path
$queriesFile = (Resolve-Path -LiteralPath (Join-Path $repoDir 'config/google_play_queries_expanded.txt')).Path

$pythonExe = Join-Path (Split-Path $repoDir -Parent) '.venv311/Scripts/python.exe'
if (-not (Test-Path -LiteralPath $pythonExe)) { $pythonExe = Join-Path $repoDir '.venv/Scripts/python.exe' }
if (-not (Test-Path -LiteralPath $pythonExe)) { throw 'Python crawler environment not found. Hay tao .venv va cai requirements truoc.' }

New-Item -ItemType Directory -Path $crawlDir -Force | Out-Null
$runPath = Join-Path $crawlDir 'google_play_process.json'
if (Test-Path -LiteralPath $runPath) {
    $previous = Get-Content -Raw -LiteralPath $runPath | ConvertFrom-Json
    $running = Get-Process -Id $previous.pid -ErrorAction SilentlyContinue
    if ($running -and $running.ProcessName -like 'python*' -and $running.StartTime.ToUniversalTime().ToString('o') -eq $previous.process_started_utc) {
        throw "Crawler dang chay (PID $($previous.pid)). Dung bang .\stop_google_play_crawl.ps1 truoc."
    }
}

$stopPath = Join-Path $crawlDir 'STOP'
if (Test-Path -LiteralPath $stopPath) { Remove-Item -LiteralPath $stopPath }

$runnerModule = if ($NoWatchdog) { 'src.ingestion.google_play_diverse' } else { 'src.ingestion.google_play_supervisor' }
$jobArgs = @(
    '-X', 'utf8', '-B', '-u', '-m', $runnerModule,
    '--hours', $Hours,
    '--workers', $Workers,
    '--max-apps', 0,
    '--pages-per-turn', $PagesPerTurn,
    '--sync-every', $SyncEvery,
    '--delay', $Delay,
    '--worker', 'teammate',
    '--shard-index', $Member,
    '--shard-count', $TotalMembers,
    '--high-review-first',
    '--assignments-file', ('"' + $assignmentsFile + '"'),
    '--apps-file', ('"' + $seedsFile + '"'),
    '--queries-file', ('"' + $queriesFile + '"'),
    '--output-dir', ('"' + $crawlDir + '"')
)

$workerProcess = Start-Process -FilePath $pythonExe -ArgumentList $jobArgs -WorkingDirectory $repoDir -WindowStyle Hidden `
    -RedirectStandardOutput (Join-Path $crawlDir 'worker_stdout.log') `
    -RedirectStandardError (Join-Path $crawlDir 'worker_stderr.log') -PassThru

$metadata = [ordered]@{
    pid = $workerProcess.Id
    process_started_utc = $workerProcess.StartTime.ToUniversalTime().ToString('o')
    mode = 'team_shard_high_review'
    watchdog = (-not [bool]$NoWatchdog)
    worker = 'teammate'
    member = $Member
    total_members = $TotalMembers
    hours = $Hours
    workers = $Workers
    delay = $Delay
    pages_per_turn = $PagesPerTurn
    sync_every = $SyncEvery
    high_review_first = $true
    assignments_file = $assignmentsFile
    seeds_file = $seedsFile
    queries_file = $queriesFile
    repo = $repoDir
}
$metadata | ConvertTo-Json | Set-Content -LiteralPath $runPath -Encoding UTF8

Write-Output "Team Google Play crawl started (PID $($workerProcess.Id)) | Member $Member / $TotalMembers"
Write-Output "Mode: 684 mega-seeds + 1,668 auto-discovery queries | High-Review-First | $Workers workers | Delay ${Delay}s"
Write-Output "Zero overlap with Son and other members (SHA-256 sharded). Watchdog: $(-not [bool]$NoWatchdog)."
Write-Output "Log: Get-Content .\data\crawled\google_play_crawl.log -Tail 20 -Wait"
Write-Output "Stop safely: .\stop_google_play_crawl.ps1"
