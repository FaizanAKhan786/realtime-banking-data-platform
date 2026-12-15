<#
.SYNOPSIS
Validate prerequisites, create venv, install dependencies, configure .env, check ports, and seed development data.
#>
param(
    [switch]$SkipInstall
)
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

Write-Host "=== Real-Time Banking Data Platform Setup ===" -ForegroundColor Cyan

# 1. Check Python & Java
$PythonExe = if (Test-Path ".venv\Scripts\python.exe") { ".venv\Scripts\python.exe" } elseif (Get-Command python -ErrorAction SilentlyContinue) { (Get-Command python).Source } else { throw "Python executable not found in PATH or .venv" }
if (-not (Test-Path $PythonExe)) { $PythonExe = "python" }
& $PythonExe --version

if (-not (Test-Path ".venv\Scripts\python.exe")) {
    Write-Host "Creating Python virtual environment (.venv)..."
    & $PythonExe -m venv .venv
}

if (-not $SkipInstall) {
    .\.venv\Scripts\python.exe -m pip install --upgrade pip
    .\.venv\Scripts\pip.exe install -r requirements.txt
}

# 2. Configure .env
if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
    Write-Host "Created .env from .env.example"
}

# 3. Check Target Ports
$Ports = @(5432, 6379, 8000, 5173, 8123, 9092)
foreach ($p in $Ports) {
    $inUse = netstat -ano | Select-String ":$p\s.*LISTENING"
    if ($inUse) { Write-Warning "Port $p is already listening." }
}

# 4. Initialize DB & Generate Development Data (10,000 transactions)
.\.venv\Scripts\python.exe -m generators.cli --profile development --seed 42 --seed-db
.\.venv\Scripts\python.exe -c "from pathlib import Path; from storage.local_analytics import LocalAnalyticalStore; from analytics.warehouse_scd import StarSchemaWarehouse; from quality.framework import DataQualityEngine; s = LocalAnalyticalStore(); s.load_from_dataset_dir(Path('data/samples')); wh = StarSchemaWarehouse(); wh.apply_scd1_branches_and_merchants(); wh.apply_scd2_customers(); wh.load_fact_transactions_incremental(); dq = DataQualityEngine(); r = dq.run_all_rules(); print('DQ Score:', r['overall_score_pct'])"

Write-Host "Setup complete! Start Lightweight Mode with: .\scripts\start-lite.ps1" -ForegroundColor Green
