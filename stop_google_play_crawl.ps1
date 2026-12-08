# Request a safe stop between pages. Current saved reviews and cursor are retained.
$stopPath = Join-Path $PSScriptRoot 'data/crawled/STOP'
New-Item -ItemType File -Path $stopPath -Force | Out-Null
Write-Output 'Safe stop requested. Wait for the current page/export to finish before restarting.'
