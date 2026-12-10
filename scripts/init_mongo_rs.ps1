$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

Write-Host ">>> Khoi tao MongoDB Replica Set 'rs0' (3 node: 100.84.230.46, 100.65.251.16, 100.94.158.70)..." -ForegroundColor Cyan
docker exec nhom12-mongo-rs mongosh -u admin -p changeme --authenticationDatabase admin --eval "
rs.initiate({
  _id: 'rs0',
  members: [
    { _id: 0, host: '100.84.230.46:27017', priority: 2 },
    { _id: 1, host: '100.65.251.16:27017', priority: 1 },
    { _id: 2, host: '100.94.158.70:27017', priority: 1 }
  ]
})
"

Start-Sleep -Seconds 3
Write-Host ">>> Trang thai MongoDB Replica Set:" -ForegroundColor Green
docker exec nhom12-mongo-rs mongosh -u admin -p changeme --authenticationDatabase admin --eval "
rs.status().members.map(m => ({name: m.name, state: m.stateStr, health: m.health}))
"
