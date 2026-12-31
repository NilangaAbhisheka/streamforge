<#
.SYNOPSIS
    Run the StreamForge unified pipeline non-interactively (e.g. via Windows Task Scheduler).

.DESCRIPTION
    Resolves the repository root from the script location, selects the project
    .venv Python interpreter, switches to the project root so .env and relative
    paths resolve reliably, writes stdout/stderr to logs/pipeline-<BatchPrefix>.log,
    and propagates the pipeline's exact exit code.

    Does not duplicate pipeline business logic or print secret/credential values.
#>
[CmdletBinding()]
param(
    [string]$BatchPrefix = "",
    [string]$OutputDir = "data/generated",
    [int]$Customers = 5,
    [int]$Orders = 10,
    [int]$Seed = 42,
    [int]$StartingOrderId = 1001,
    [double]$InvalidRate = 0.0,
    [switch]$NoOverwrite,
    [string]$PythonPath = "",
    [string]$LogDir = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Continue"

$ProjectRoot = Split-Path -Parent $PSScriptRoot
if ([string]::IsNullOrWhiteSpace($PythonPath)) {
    $PythonPath = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
}
if ([string]::IsNullOrWhiteSpace($LogDir)) {
    $LogDir = Join-Path $ProjectRoot "logs"
}
if ([string]::IsNullOrWhiteSpace($BatchPrefix)) {
    $Timestamp = Get-Date -Format "yyyyMMdd-HHmmss"
    $BatchPrefix = "sched-$Timestamp"
}

if (-not (Test-Path -LiteralPath $LogDir)) {
    New-Item -ItemType Directory -Path $LogDir -Force | Out-Null
}
$SafePrefix = $BatchPrefix -replace '[^A-Za-z0-9._-]', '_'
$LogFile = Join-Path $LogDir "pipeline-$SafePrefix.log"

$StartTime = Get-Date -Format "o"
$HeaderLines = @(
    "=== StreamForge Scheduled Run ==="
    "start_time=$StartTime"
    "project_root=$ProjectRoot"
    "python_path=$PythonPath"
    "batch_prefix=$BatchPrefix"
    "output_dir=$OutputDir"
    "customers=$Customers"
    "orders=$Orders"
    "seed=$Seed"
    "starting_order_id=$StartingOrderId"
    "invalid_rate=$InvalidRate"
    "overwrite=$(-not $NoOverwrite)"
)
$HeaderLines | Out-File -FilePath $LogFile -Encoding utf8 -Append

if (-not (Test-Path -LiteralPath $PythonPath -PathType Leaf)) {
    $Msg = "ERROR: Python interpreter not found at: $PythonPath"
    $Msg | Out-File -FilePath $LogFile -Encoding utf8 -Append
    Write-Error $Msg
    "end_time=$(Get-Date -Format 'o')`nexit_code=1" | Out-File -FilePath $LogFile -Encoding utf8 -Append
    exit 1
}

$PipelineArgs = @(
    "-m", "batch.pipeline",
    "--batch-prefix", $BatchPrefix,
    "--output-dir", $OutputDir,
    "--customers", $Customers,
    "--orders", $Orders,
    "--seed", $Seed,
    "--starting-order-id", $StartingOrderId,
    "--invalid-rate", $InvalidRate
)
if (-not $NoOverwrite) {
    $PipelineArgs += "--overwrite"
}

$ExitCode = 1
Push-Location -LiteralPath $ProjectRoot
try {
    & $PythonPath @PipelineArgs 2>&1 | ForEach-Object {
        $Line = $_.ToString()
        $Line | Out-File -FilePath $LogFile -Encoding utf8 -Append
        Write-Output $Line
    }
    if ($null -ne $LASTEXITCODE) {
        $ExitCode = [int]$LASTEXITCODE
    }
}
catch {
    $ErrText = "ERROR: Failed to launch pipeline: $($_.Exception.Message)"
    $ErrText | Out-File -FilePath $LogFile -Encoding utf8 -Append
    Write-Error $ErrText
    $ExitCode = 1
}
finally {
    Pop-Location
}

$EndTime = Get-Date -Format "o"
@(
    "end_time=$EndTime"
    "exit_code=$ExitCode"
) | Out-File -FilePath $LogFile -Encoding utf8 -Append

exit $ExitCode
