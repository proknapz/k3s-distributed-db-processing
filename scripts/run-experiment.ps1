param(
    [Parameter(Mandatory)][string[]]$Scenarios,
    [Parameter(Mandatory)][string]$Image,
    [int]$Repeats = 3,
    [int]$Seed = 42,
    [int]$Rows = 10000,
    [int]$ChunkSize = 2000,
    [int]$Partitions = 4,
    [hashtable]$ReplicaCounts = @{},
    [string]$ApiUrl = "http://localhost:30080",
    [string]$Results = "results",
    [string]$DatabaseHost = "postgres",
    [string]$DatabaseName = "dbp",
    [string]$ComputeNode,
    [string]$WslDistro,
    [string]$KubeConfig = $env:KUBECONFIG,
    [int]$ReadyTimeoutSeconds = 300
)
$ErrorActionPreference = "Stop"
$validScenarios = @("scenario-1-none", "scenario-2-resources", "scenario-3-policies",
    "scenario-3a-spread", "scenario-3b-plus-anti-affinity", "scenario-3c-plus-affinity",
    "scenario-3d-plus-taint")
if ($Repeats -lt 1) { throw "Repeats must be positive" }
if ($Rows -lt 1 -or $ChunkSize -lt 1000 -or $Partitions -lt 1) { throw "Invalid workload parameters" }
foreach ($scenario in $Scenarios) {
    if ($scenario -notin $validScenarios) { throw "Unsupported experiment scenario: $scenario" }
}
if ($Scenarios -contains "scenario-1-none" -and $Scenarios[0] -ne "scenario-1-none") {
    throw "Put scenario-1-none first so later CPU-limit proxies can use its run-1 baseline"
}

$root = Split-Path $PSScriptRoot -Parent
$python = Join-Path $root ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $python)) { $python = (Get-Command python -ErrorAction Stop).Source }
$kubectl = (Get-Command kubectl -ErrorAction Stop).Source
if (-not $KubeConfig) { $KubeConfig = Join-Path $env:USERPROFILE ".kube\config" }
$kubectlPrefix = @("--kubeconfig=$KubeConfig")
$resultsPath = Join-Path $root $Results
New-Item -ItemType Directory -Force -Path $resultsPath | Out-Null

function Invoke-Kubectl([string[]]$Arguments) {
    & $kubectl @kubectlPrefix @Arguments
    if ($LASTEXITCODE -ne 0) { throw "kubectl failed ($LASTEXITCODE): $($Arguments -join ' ')" }
}
function Set-ComputeTaint([bool]$Enabled) {
    if (-not $ComputeNode) {
        if ($Enabled) { throw "-ComputeNode is required when running scenario-3-policies" }
        return
    }
    if ($Enabled) {
        Invoke-Kubectl @("label", "node", $ComputeNode, "dbp/compute=true", "--overwrite")
        Invoke-Kubectl @("taint", "node", $ComputeNode, "dedicated=compute:NoSchedule", "--overwrite")
    } else {
        # kubectl returns nonzero when the taint was already absent.
        & $kubectl @kubectlPrefix "taint" "node" $ComputeNode "dedicated=compute:NoSchedule-" *> $null
    }
}
function Reset-Database {
    $arguments = @("-n", "dbp", "exec", "statefulset/$DatabaseHost", "-c", "postgres", "--",
        "psql", "-U", "dbp", "-d", $DatabaseName, "-v", "ON_ERROR_STOP=1", "-c",
        "TRUNCATE TABLE records, jobs RESTART IDENTITY CASCADE;")
    if ($WslDistro) {
        & wsl.exe -d $WslDistro -u root -- /usr/local/bin/k3s kubectl @arguments
        if ($LASTEXITCODE -ne 0) { throw "Database reset failed via WSL ($LASTEXITCODE)" }
    } else {
        Invoke-Kubectl $arguments
    }
}
function Invoke-Workload([int]$RowCount, [string]$Scenario, [string]$MetricsFile, [string]$Baseline) {
    $workArgs = @((Join-Path $PSScriptRoot "run-workload.py"), "--api-url", $ApiUrl,
        "--scenario", $Scenario, "--seed", "$Seed", "--rows", "$RowCount",
        "--chunk-size", "$ChunkSize", "--partitions", "$Partitions")
    foreach ($entry in $ReplicaCounts.GetEnumerator()) { $workArgs += @("--replica", "$($entry.Key)=$($entry.Value)") }
    if ($MetricsFile) { $workArgs += @("--metrics-output", $MetricsFile) }
    if ($Baseline -and (Test-Path -LiteralPath $Baseline)) { $workArgs += @("--baseline-csv", $Baseline) }
    & $python @workArgs
    if ($LASTEXITCODE -ne 0) { throw "Workload failed for $Scenario (exit $LASTEXITCODE)" }
}

try {
    foreach ($scenario in $Scenarios) {
        Set-ComputeTaint ($scenario -eq "scenario-3-policies")
        Write-Host "`n=== Deploying $scenario ===" -ForegroundColor Cyan
        $deployArgs = @{
            Scenario = $scenario
            Image = $Image
            ReplicaCounts = $ReplicaCounts
            KubeConfig = $KubeConfig
            DatabaseHost = $DatabaseHost
            DatabaseName = $DatabaseName
        }
        & (Join-Path $PSScriptRoot "deploy.ps1") @deployArgs
        if ($LASTEXITCODE -ne 0) { throw "Deployment failed for $scenario" }
        Invoke-Kubectl @("-n", "dbp", "wait", "--for=condition=Ready", "pods", "--all",
            "--timeout=$($ReadyTimeoutSeconds)s")

        $scenarioPath = Join-Path $resultsPath $scenario
        New-Item -ItemType Directory -Force -Path $scenarioPath | Out-Null
        Reset-Database
        $warmupRows = [Math]::Min($Rows, 1000)
        Invoke-Workload $warmupRows $scenario $null $null
        # Remove warm-up data so the first measurement starts clean.
        Reset-Database
        for ($run = 1; $run -le $Repeats; $run++) {
            Write-Host "--- $scenario repeat $run/$Repeats ---" -ForegroundColor Yellow
            Reset-Database
            $csvPath = Join-Path $scenarioPath "run-$run.csv"
            $baseline = $null
            if ($scenario -ne "scenario-1-none") {
                $baseline = Join-Path (Join-Path $resultsPath "scenario-1-none") "run-1.csv"
            }
            Invoke-Workload $Rows $scenario $csvPath $baseline
        }
    }
} finally {
    Set-ComputeTaint $false
}
Write-Host "Experiment runs written beneath $resultsPath" -ForegroundColor Green
