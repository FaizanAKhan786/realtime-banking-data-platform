$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
$env:PATH = "C:\Program Files\nodejs;" + $env:PATH

.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\pytest.exe -m "not performance" --cov --cov-report=term-missing
Push-Location frontend
& "C:\Program Files\nodejs\npm.cmd" test
& "C:\Program Files\nodejs\npm.cmd" run build
Pop-Location
