$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
Write-Host "Starting Full Docker Mode (all profiles)..." -ForegroundColor Cyan
docker compose --profile full up -d --build
Write-Host "Waiting for Kafka Connect & registering Debezium connector..."
Start-Sleep -Seconds 10
.\.venv\Scripts\python.exe -c "from connectors.debezium.register_connector import register_debezium_connector; print(register_debezium_connector())"
Write-Host "Services started. Dashboard: http://localhost:5173 | API: http://localhost:8000/docs | Grafana: http://localhost:3000" -ForegroundColor Green
