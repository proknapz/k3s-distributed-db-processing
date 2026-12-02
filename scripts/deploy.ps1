param(
    [ValidateSet("scenario-1-none", "scenario-2-resources", "scenario-3-policies",
        "scenario-3a-spread", "scenario-3b-plus-anti-affinity", "scenario-3c-plus-affinity",
        "scenario-3d-plus-taint", "distributed-workers", "single-node")]
    [string]$Scenario = "scenario-3-policies",
    [string]$Image,
    [string[]]$Workers,
    [string]$RegistryUser,
    [string]$RegistryToken,
    [string]$DatabaseHost = "postgres",
    [string]$DatabaseName = "dbp",
    [hashtable]$ReplicaCounts = @{},
    [string]$KubeConfig = $env:KUBECONFIG
)
$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent
$kubectl = (Get-Command kubectl -ErrorAction Stop).Source
$appDeployments = @("api", "validate", "clean", "dedupe", "stats", "anomaly", "sort", "report", "join")
$stageDeployments = @("validate", "clean", "dedupe", "stats", "anomaly", "sort", "report", "join")

if (-not $KubeConfig) { $KubeConfig = Join-Path $env:USERPROFILE ".kube\config" }
$kubectlArgs = @("--kubeconfig=$KubeConfig")
function Invoke-Kubectl([string[]]$Arguments) {
    & $kubectl @kubectlArgs @Arguments
    if ($LASTEXITCODE -ne 0) { throw "kubectl failed ($LASTEXITCODE): $($Arguments -join ' ')" }
}

$sha = (& git -C $root rev-parse HEAD).Trim()
if ($LASTEXITCODE -ne 0 -or $sha -notmatch '^[0-9a-f]{40}$') { throw "Could not resolve a full commit SHA" }
if (-not $Image) {
    if ($Workers) {
        $Image = "dbp-platform:$sha"
    } else {
        $remote = (& git -C $root remote get-url origin).Trim()
        if ($LASTEXITCODE -ne 0 -or $remote -notmatch 'github\.com[:/](?<repo>[^\s]+?)(?:\.git)?$') {
            throw "Provide -Image <registry>/dbp-platform:<commit-sha>; could not derive a GHCR image from origin."
        }
        $repoPath = $Matches.repo.ToLowerInvariant()
        $Image = "ghcr.io/$repoPath/dbp-platform:$sha"
    }
}
if ($Image -notmatch ':[0-9a-f]{40}$') { throw "Image must end in the full commit SHA tag: $Image" }

if ($Workers) {
    & docker build -t $Image (Join-Path $root "app")
    if ($LASTEXITCODE -ne 0) { throw "docker build failed" }
    $tar = Join-Path $env:TEMP "dbp-platform-$sha.tar"
    & docker save -o $tar $Image
    if ($LASTEXITCODE -ne 0) { throw "docker save failed" }
    foreach ($worker in $Workers) {
        & scp $tar "${worker}:/tmp/dbp-platform-$sha.tar"
        if ($LASTEXITCODE -ne 0) { throw "scp failed for $worker" }
        & ssh $worker "sudo k3s ctr images import /tmp/dbp-platform-$sha.tar && rm /tmp/dbp-platform-$sha.tar"
        if ($LASTEXITCODE -ne 0) { throw "image import failed for $worker" }
    }
}

# Namespace and credentials are applied first so fresh deployments and repeats work.
Invoke-Kubectl @("apply", "-f", (Join-Path $root "k8s/base/namespace.yaml"))
$secretArgs = @("-n", "dbp", "get", "secret", "postgres-credentials")
& $kubectl @kubectlArgs @secretArgs *> $null
if ($LASTEXITCODE -ne 0) {
    $bytes = New-Object byte[] 24
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    $password = [Convert]::ToBase64String($bytes) -replace "[^A-Za-z0-9]", "x"
    Invoke-Kubectl @("-n", "dbp", "create", "secret", "generic", "postgres-credentials",
        "--from-literal=POSTGRES_DB=dbp", "--from-literal=POSTGRES_USER=dbp",
        "--from-literal=POSTGRES_PASSWORD=$password")
}

if ($RegistryUser) {
    if (-not $RegistryToken) { throw "-RegistryToken is required with -RegistryUser" }
    $registryYaml = & $kubectl @kubectlArgs -n dbp create secret docker-registry regcred `
        --docker-server=ghcr.io "--docker-username=$RegistryUser" "--docker-password=$RegistryToken" `
        --dry-run=client -o yaml
    if ($LASTEXITCODE -ne 0) { throw "could not prepare regcred" }
    $registryYaml | & $kubectl @kubectlArgs apply -f -
    if ($LASTEXITCODE -ne 0) { throw "could not apply regcred" }
}

$overlay = Join-Path $root "k8s/overlays/$Scenario"
$manifest = & $kubectl @kubectlArgs kustomize $overlay
if ($LASTEXITCODE -ne 0) { throw "Could not build overlay $Scenario" }
$manifestText = ($manifest -join "`n") -replace 'dbp-platform:SHA', $Image
if ($DatabaseHost -notmatch '^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') { throw "Invalid DatabaseHost: $DatabaseHost" }
if ($DatabaseName -notmatch '^[a-z][a-z0-9_]*$') { throw "Invalid DatabaseName: $DatabaseName" }
$currentConfigJson = & $kubectl @kubectlArgs -n dbp get configmap app-config -o json --ignore-not-found 2>$null
$databaseConfigChanged = $true
if ($LASTEXITCODE -eq 0 -and $currentConfigJson) {
    $currentConfig = ($currentConfigJson -join "`n") | ConvertFrom-Json
    $databaseConfigChanged = ($currentConfig.data.PGHOST -ne $DatabaseHost) -or
        ($currentConfig.data.PGDATABASE -ne $DatabaseName)
}

# Existing PostgreSQL StatefulSets can have a legacy immutable selector and a local PVC.
# Apply workloads without replacing that identity, then patch only its mutable pod template.
$existingDatabase = & $kubectl @kubectlArgs -n dbp get statefulset $DatabaseHost -o name --ignore-not-found 2>$null
if ($LASTEXITCODE -ne 0) { throw "Could not inspect StatefulSet/$DatabaseHost" }
$preservePostgres = [bool]$existingDatabase
if ($DatabaseHost -ne "postgres" -and -not $preservePostgres) {
    throw "StatefulSet/$DatabaseHost does not exist; create the database StatefulSet before deploying this scenario."
}
$python = Join-Path $root ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $python)) { $python = (Get-Command python -ErrorAction Stop).Source }
$manifestInputPath = Join-Path $env:TEMP "dbp-deploy-$PID-rendered.yaml"
$manifestOutputPath = Join-Path $env:TEMP "dbp-deploy-$PID-apply.yaml"
$postgresPatchPath = Join-Path $env:TEMP "dbp-deploy-$PID-postgres-patch.json"
[System.IO.File]::WriteAllText($manifestInputPath, $manifestText, [System.Text.UTF8Encoding]::new($false))
$prepareArgs = @((Join-Path $PSScriptRoot "prepare-deploy-manifest.py"),
    "--input", $manifestInputPath, "--output", $manifestOutputPath,
    "--postgres-patch", $postgresPatchPath,
    "--database-host", $DatabaseHost, "--database-name", $DatabaseName)
if ($preservePostgres) { $prepareArgs += "--preserve-postgres" }
& $python @prepareArgs
if ($LASTEXITCODE -ne 0) { throw "Could not prepare scenario $Scenario for the existing PostgreSQL StatefulSet." }
Invoke-Kubectl @("apply", "-f", $manifestOutputPath)
if ($preservePostgres) {
    Invoke-Kubectl @("-n", "dbp", "patch", "statefulset", $DatabaseHost,
        "--type=strategic", "--patch-file", $postgresPatchPath)
}
Remove-Item -LiteralPath $manifestInputPath, $manifestOutputPath, $postgresPatchPath -ErrorAction SilentlyContinue

# Keep experiment traffic on the selected database without changing the PostgreSQL PVC.
# The ConfigMap is in the prepared manifest, so new pods see these values on first start.
Invoke-Kubectl @("-n", "dbp", "set", "env", "deployment/api", "DBP_SCENARIO=$Scenario")
if ($databaseConfigChanged) {
    foreach ($deployment in @("api") + $stageDeployments) {
        Invoke-Kubectl @("-n", "dbp", "rollout", "restart", "deployment/$deployment")
    }
}

if ($RegistryUser) {
    $patch = '{"spec":{"template":{"spec":{"imagePullSecrets":[{"name":"regcred"}]}}}}'
    foreach ($deployment in $appDeployments) {
        Invoke-Kubectl @("-n", "dbp", "patch", "deployment", $deployment, "--type=merge", "-p", $patch)
    }
}

foreach ($name in $ReplicaCounts.Keys) {
    if ($name -notin $stageDeployments) { throw "Unknown stage deployment in ReplicaCounts: $name" }
    $replicas = [int]$ReplicaCounts[$name]
    if ($replicas -lt 0) { throw "Replica count for $name cannot be negative" }
    Invoke-Kubectl @("-n", "dbp", "scale", "deployment/$name", "--replicas=$replicas")
}

Invoke-Kubectl @("-n", "dbp", "rollout", "status", "statefulset/$DatabaseHost", "--timeout=300s")
foreach ($deployment in @("api", "redis") + $stageDeployments) {
    Invoke-Kubectl @("-n", "dbp", "rollout", "status", "deployment/$deployment", "--timeout=300s")
}
Invoke-Kubectl @("-n", "dbp", "get", "pods", "-o", "wide", "--show-labels")
Write-Host "`nScenario $Scenario deployed with $Image" -ForegroundColor Green
Write-Host "Open http://<node-ip-or-tailscale-ip>:30080" -ForegroundColor Green
