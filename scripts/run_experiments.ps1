$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
python .\scripts\run_experiments.py @args
exit $LASTEXITCODE
