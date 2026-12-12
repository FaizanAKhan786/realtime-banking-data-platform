param(
    [switch]$ConfirmReset
)
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

if (-not $ConfirmReset) {
    $answer = Read-Host "WARNING: This will delete local DuckDB, SQLite, Delta, and Checkpoint data. Type YES to confirm"
    if ($answer -ne "YES") {
        Write-Host "Reset cancelled. No data was deleted." -ForegroundColor Yellow
        exit 0
    }
}

.\scripts\stop.ps1
foreach ($dir in @("data\delta", "data\checkpoints", "data\quarantine", "data\local_db", "data\generated")) {
    if (Test-Path $dir) {
        Remove-Item -Recurse -Force $dir
        Write-Host "Removed $dir"
    }
}
Write-Host "Local runtime data reset complete." -ForegroundColor Green
