$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
Write-Host "=== Platform Status ===" -ForegroundColor Cyan
foreach ($svc in @(@{Name="FastAPI"; Url="http://127.0.0.1:8000/health"}, @{Name="Frontend"; Url="http://127.0.0.1:5173"})) {
    try {
        $resp = Invoke-WebRequest -Uri $svc.Url -UseBasicParsing -TimeoutSec 2
        Write-Host "$($svc.Name): UP ($($resp.StatusCode))" -ForegroundColor Green
    } catch {
        Write-Host "$($svc.Name): DOWN" -ForegroundColor Yellow
    }
}
