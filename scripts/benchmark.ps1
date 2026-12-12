$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
.\.venv\Scripts\python.exe -m benchmarks.scripts.run_benchmarks --scales 10000 100000
