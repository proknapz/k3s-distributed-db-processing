param(
    [Parameter(Mandatory)][string]$Image,
    [int[]]$Sizes = @(10000, 50000, 100000, 250000),
    [int]$Seed = 42,
    [int]$ChunkSize = 250000,
    [int]$Partitions = 8,
    [hashtable]$ReplicaCounts = @{},
    [string]$ApiUrl = "http://localhost:30080",
    [string]$Output = "results/sizing.csv",
    [string]$KubeConfig = $env:KUBECONFIG
)
$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent
$python = Join-Path $root ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $python)) { $python = (Get-Command python -ErrorAction Stop).Source }
$sizes = @($Sizes)
if ($sizes.Count -eq 0 -or $sizes[0] -lt 1) { throw "Sizes must be positive row counts" }
for ($i = 1; $i -lt $sizes.Count; $i++) {
    if ($sizes[$i] -le $sizes[$i - 1]) { throw "Sizes must be strictly increasing" }
}
$outputPath = Join-Path $root $Output
$outputDir = Split-Path -Parent $outputPath
New-Item -ItemType Directory -Force -Path $outputDir | Out-Null
$rows = [System.Collections.Generic.List[object]]::new()

$deployArgs = @("-Scenario", "single-node", "-Image", $Image, "-ReplicaCounts", $ReplicaCounts)
if ($KubeConfig) { $deployArgs += @("-KubeConfig", $KubeConfig) }
& (Join-Path $PSScriptRoot "deploy.ps1") @deployArgs
if ($LASTEXITCODE -and $LASTEXITCODE -ne 0) { throw "single-node deployment failed" }

foreach ($size in $sizes) {
    $metrics = Join-Path $outputDir "single-node-$size.csv"
    $resultJson = Join-Path $outputDir "single-node-$size.json"
    $workloadArgs = @((Join-Path $PSScriptRoot "run-workload.py"), "--api-url", $ApiUrl,
        "--scenario", "single-node", "--seed", "$Seed", "--rows", "$size",
        "--chunk-size", "$ChunkSize", "--partitions", "$Partitions",
        "--metrics-output", $metrics, "--result-json", $resultJson)
    foreach ($stage in $ReplicaCounts.Keys) { $workloadArgs += @("--replica", "$stage=$($ReplicaCounts[$stage])") }
    & $python @workloadArgs
    if ($LASTEXITCODE -ne 0) { throw "workload failed for dataset size $size" }

    $data = Import-Csv -LiteralPath $metrics
    $run = $data | Where-Object record_type -eq "run" | Select-Object -First 1
    $nodeSamples = @($data | Where-Object { $_.record_type -eq "node_sample" -and $_.node_is_worker -eq "true" })
    $podRows = @($data | Where-Object record_type -eq "pod")
    $cpu = @($nodeSamples | ForEach-Object { [double]$_.cpu_millicores } | Where-Object { $_ -ge 0 })
    $memory = @($nodeSamples | ForEach-Object { [double]$_.memory_bytes } | Where-Object { $_ -ge 0 })
    $rows.Add([pscustomobject]@{
        dataset_rows = $size
        seed = $Seed
        completion_seconds = $run.end_to_end_seconds
        peak_worker_cpu_millicores = if ($cpu.Count) { ($cpu | Measure-Object -Maximum).Maximum } else { "" }
        peak_worker_memory_bytes = if ($memory.Count) { ($memory | Measure-Object -Maximum).Maximum } else { "" }
        oomkills = ($podRows | Measure-Object -Property oomkills -Sum).Sum
        evictions = ($podRows | Measure-Object -Property evictions -Sum).Sum
        status = if ($run.metrics_error) { "completed_with_metrics_errors" } else { "completed" }
        metrics_file = Split-Path -Leaf $metrics
    })
}
$rows | Export-Csv -LiteralPath $outputPath -NoTypeInformation
Write-Host "Sizing summary: $outputPath" -ForegroundColor Green
