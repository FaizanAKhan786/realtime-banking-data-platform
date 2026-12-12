$ErrorActionPreference = "Continue"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

foreach ($pidFile in @(".api.pid", ".ui.pid")) {
    if (Test-Path $pidFile) {
        $procId = Get-Content $pidFile
        Stop-Process -Id $procId -Force -ErrorAction SilentlyContinue
        Remove-Item $pidFile -Force -ErrorAction SilentlyContinue
    }
}
docker compose --profile full down 2>$null
Write-Host "Platform services stopped." -ForegroundColor Yellow
