$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

Write-Host "Starting Lightweight Local Mode (FastAPI + React Vite)..." -ForegroundColor Cyan
$env:PATH = "C:\Program Files\nodejs;" + $env:PATH

$ApiProc = Start-Process -FilePath "$Root\.venv\Scripts\python.exe" -ArgumentList "-m", "uvicorn", "api.main:app", "--host", "127.0.0.1", "--port", "8000" -PassThru -WindowStyle Minimized
$ApiProc.Id | Out-File "$Root\.api.pid" -Encoding ascii

$UiProc = Start-Process -FilePath "C:\Program Files\nodejs\npm.cmd" -ArgumentList "run", "dev", "--", "--port", "5173", "--host", "127.0.0.1" -WorkingDirectory "$Root\frontend" -PassThru -WindowStyle Minimized
$UiProc.Id | Out-File "$Root\.ui.pid" -Encoding ascii

Write-Host "FastAPI running on http://127.0.0.1:8000 (PID $($ApiProc.Id))"
Write-Host "React Dashboard running on http://127.0.0.1:5173 (PID $($UiProc.Id))" -ForegroundColor Green
