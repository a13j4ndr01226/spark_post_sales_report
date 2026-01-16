$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON = (Get-Command python).Source

$PROJECT_ROOT = Split-Path $PSScriptRoot -Parent
Set-Location $PROJECT_ROOT

& "$env:CONDA_PREFIX\Scripts\spark-submit.cmd" src/autoinc_spark.py
