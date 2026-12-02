# Distributed Database Processing Platform (K3s)

Users submit database-processing jobs in a web UI. The API creates the stage plan and independent
tasks in PostgreSQL at job submission. Each stage has its own Deployment; its pods claim only that
stage's tasks atomically (`FOR UPDATE SKIP LOCKED`) and write inspectable outputs to PostgreSQL.

```
 browser -> api (NodePort 30080) -> PostgreSQL (queue + data, node-local PVC)
                                         ^
             validate -> clean -> dedupe -> stats -> anomaly -> sort -> report
                         stage-specific Kubernetes Deployments
```

## Layout

| Path | Purpose |
|---|---|
| `app/dbp/api.py`, `static/index.html` | FastAPI app + web UI (create dataset, submit jobs, see per-node distribution) |
| `app/dbp/worker.py` | Worker loop: claim, process, save, finalize/reduce, recover lost tasks |
| `app/dbp/processing.py` | Split / run / reduce for each task type |
| `k8s/base/`, `k8s/overlays/` | Kustomize base and resource/placement scenarios for PostgreSQL, API, Redis, and stage workers |
| `scripts/deploy.ps1` | Create DB secret, deploy a selected scenario, and use a commit-SHA image |
| `.github/workflows/build-image.yml` | Builds and pushes the image to GHCR on every push to `main` |

Task types: Calculate Statistics, Find Duplicates, Join Records on Key, Detect Anomalies,
Sort Data, Generate Report. The join operation compares distinct record pairs sharing a key
and reports the pair count and sum of absolute value differences without storing joined rows.
(Compare Datasets is not implemented yet; add a runner/reducer pair in `processing.py`.)
Anomaly detection uses z-scores computed per chunk, which is an approximation on random data.

## Breaking changes

- Processing jobs now create stage-specific tasks at submission. API clients should treat
  `completed` as the terminal success status (the old worker used `done`) and can read
  per-stage progress from `GET /api/jobs/{id}`.
- Dataset generation now runs as PostgreSQL setup during `POST /api/dataset` and returns
  after the insert completes. Pass `seed` to reproduce the generated dataset; the response
  still includes a completed job ID for the UI.



The workflow publishes `ghcr.io/<you>/<repo>/dbp-platform:<commit-sha>`. The DB password is **not** in the repo;
`deploy.ps1` generates it and stores it only in the cluster. If the GHCR package is private, either
make it public (Package settings) or pass `-RegistryUser`/`-RegistryToken` (a PAT with `read:packages`) to the deploy script.

> **Per-machine command list (master, worker 1, worker 2): see [docs/NODE-SETUP.md](docs/NODE-SETUP.md).**

## 1. K3s over Tailscale (optional, lets the nodes live on different networks)

Install Tailscale on the master and both workers (`tailscale up`), then note each node's address (`tailscale ip -4`).

### Master Node Setup (Windows PC with WSL)

**On your Windows PC with internet access:**

1. Download the K3s binary:
```powershell
mkdir C:\k3s-install
cd C:\k3s-install

# Get latest release (or specify version like v1.37.1)
$latestRelease = ((Invoke-WebRequest -Uri "https://api.github.com/repos/k3s-io/k3s/releases/latest" -UseBasicParsing).Content | ConvertFrom-Json)
$downloadUrl = $latestRelease.assets | Where-Object {$_.name -eq "k3s"} | Select-Object -ExpandProperty browser_download_url
Invoke-WebRequest -Uri $downloadUrl -OutFile "k3s"

# Verify file size is ~80-150MB
ls -la k3s
```

**In WSL on that same PC:**

2. Copy K3s binary and start the control-plane:
```bash
# Copy from Windows to WSL
cp /mnt/c/k3s-install/k3s /tmp/k3s
chmod +x /tmp/k3s

# Get your Tailscale IP
MASTER_IP=$(tailscale ip -4)
echo "Master IP: $MASTER_IP"

# Start K3s server with Tailscale networking
sudo /tmp/k3s server \
  --node-ip $MASTER_IP \
  --advertise-address $MASTER_IP \
  --tls-san $MASTER_IP \
  --tls-san 127.0.0.1 \
  --tls-san localhost \
  --flannel-iface tailscale0 \
  --node-taint node-role.kubernetes.io/control-plane=true:NoSchedule \
  --write-kubeconfig-mode 644
```

3. Verify the master is running (in a new WSL terminal):
```bash
sudo /tmp/k3s kubectl get nodes
```

4. Get the node token for workers:
```bash
sudo cat /var/lib/rancher/k3s/server/node-token
```

### Worker Node Setup (any machine on Tailscale)

On each worker machine (after installing Tailscale and getting its IP):

```bash
MASTER_IP=<master-tailscale-ip>
NODE_IP=$(tailscale ip -4)
TOKEN=<token-from-master>

curl -sfL https://get.k3s.io | K3S_URL=https://$MASTER_IP:6443 K3S_TOKEN=$TOKEN sh -s - agent \
  --node-ip $NODE_IP \
  --flannel-iface tailscale0
```

### Access from your PC

On your PC (also on the tailnet):

```bash
# Copy kubeconfig from master via Tailscale
scp user@<master-ts-ip>:/etc/rancher/k3s/k3s.yaml ~/.kube/config

# Update the server address (if needed)
sed -i 's/127.0.0.1/<master-ts-ip>/g' ~/.kube/config

# Verify connectivity
kubectl get nodes
```

**Troubleshooting:**
- If pods on different nodes cannot communicate, check Tailscale ACLs allow traffic between nodes
- If `kubectl` gets certificate errors, ensure `--tls-san` includes the IP you're connecting with
- If K3s fails to start due to port in use: `sudo pkill -9 -f k3s; sudo rm -rf /var/lib/rancher/k3s`

## 2. Deploy

Build workflow images are tagged with the commit SHA. Select one of the scenarios:

```powershell
# No resource requests/limits or placement rules
.\scripts\deploy.ps1 -Scenario scenario-1-none -Image ghcr.io/<you>/<repo>/dbp-platform:<40-char-commit-sha>

# Resources only, or resources plus all placement policies
.\scripts\deploy.ps1 -Scenario scenario-2-resources -Image ghcr.io/<you>/<repo>/dbp-platform:<40-char-commit-sha>
.\scripts\deploy.ps1 -Scenario scenario-3-policies -Image ghcr.io/<you>/<repo>/dbp-platform:<40-char-commit-sha>
```

For the stepwise policy experiments use `scenario-3a-spread`, `scenario-3b-plus-anti-affinity`,
`scenario-3c-plus-affinity`, then `scenario-3d-plus-taint`. `single-node` places all pods on the
node labeled `dbp/db=true` for sizing experiments. The deploy script does not label or taint nodes;
see [docs/MANUAL-STEPS.md](docs/MANUAL-STEPS.md) for commands you run yourself.

For a workload that must run across the two intended workers, label only those nodes and deploy
the `distributed-workers` overlay:

```bash
sudo k3s kubectl label node k3s-node laptop-r10q787a dbp/pipeline-worker=true --overwrite
```

```powershell
.\scripts\deploy.ps1 -Scenario distributed-workers -Image ghcr.io/<you>/<repo>/dbp-platform:<40-char-commit-sha>
```

This overlay runs two replicas of each stage, requires the `dbp/pipeline-worker=true` label, and
uses hard pod anti-affinity plus topology spread to place one replica of each stage on each worker.
It tolerates the compute taint on `k3s-node`. A worker being offline or short on resources can leave
a replica Pending rather than concentrating both replicas on one node. For a job with enough
partitions, both nodes can claim tasks for the same stage; single reduce tasks still run on one
worker. The job detail page reports actual task claims by node.

The deploy script creates the `postgres-credentials` secret once, applies the selected overlay,
and waits for PostgreSQL, API, Redis, and every stage Deployment. Re-running it keeps the database
password and updates the image and resources. A commit-SHA image tag is required; `latest` is not used.
For a local image copied to nodes over SSH, provide `-Workers user@<node>,... -Image dbp-platform:<40-char-commit-sha>`.

Open `http://<node-tailscale-ip>:30080` from any device on your tailnet, generate a dataset
(e.g. 2,000,000 rows), and submit jobs. The job detail shows how many tasks each node claimed
and its CPU busy time. The app has no login, so do not expose it with Tailscale Funnel.

The web UI's **Allocation scenario** selector records the scenario with each job and accepts a
submission only when that scenario is currently deployed. To switch the active scenario, use
`scripts/deploy.ps1 -Scenario ...` first; the UI displays the active scenario and explains when
the selected one needs deployment. This prevents runs from being mislabeled.

## Experiments

```bash
kubectl -n dbp get deploy,statefulset,svc,pods -o wide --show-labels
kubectl top nodes; kubectl top pods -n dbp           # metrics-server ships with K3s
kubectl -n dbp logs deploy/validate --tail=20
kubectl -n dbp logs deploy/clean --tail=20
kubectl -n dbp logs deploy/dedupe --tail=20
kubectl -n dbp logs deploy/stats --tail=20
kubectl -n dbp logs deploy/anomaly --tail=20
kubectl -n dbp logs deploy/sort --tail=20
kubectl -n dbp logs deploy/report --tail=20
```

Validate that the placement table matches the rendered policy overlay:

```powershell
python -m pip install -r scripts/requirements-check-policies.txt
python scripts/check-policies.py
```

Run a seeded Full pipeline workload and collect the per-run CSV:

```powershell
python scripts/run-workload.py --scenario scenario-3-policies --seed 42 --rows 10000 `
  --chunk-size 2000 --partitions 4 --replica dedupe=2 --replica anomaly=2 `
  --metrics-output results/scenario-3-policies/run-1.csv
```

The runner waits for the job and can collect metrics at 5-second intervals while it runs. For a
baseline-relative CPU-limit proxy, pass `--baseline-csv` pointing to a scenario 1 run CSV. To run
increasing dataset sizes on the single-node overlay and aggregate node peaks, OOMKills, evictions,
and completion time:

```powershell
.\scripts\size-single-node.ps1 -Image ghcr.io/<you>/<repo>/dbp-platform:<40-char-commit-sha> `
  -Sizes 10000,50000,100000,250000 -Seed 42 -ChunkSize 2000 -Partitions 4
```

Each stage has its own Deployment and replica count. `-ReplicaCounts @{ dedupe = 4; anomaly = 4 }`
overrides stage counts during deployment. The scheduler is the default Kubernetes scheduler in all
scenarios; the experiment changes resource requests/limits and placement rules only.

Run controlled repeats with the Step 7 orchestrator. It deploys each scenario by the required
commit-SHA image, waits for Ready pods, truncates run data, runs a discarded warm-up, truncates
again, then writes each measured repeat to `results/<scenario>/run-<n>.csv`. Each scenario receives
one discarded warm-up before its measured repeats:

```powershell
.\scripts\run-experiment.ps1 -Scenarios @("scenario-1-none", "scenario-2-resources", "scenario-3-policies") `
  -Repeats 3 -Seed 42 -Rows 10000 -ChunkSize 2000 -Partitions 4 `
  -ReplicaCounts @{ dedupe = 2; anomaly = 2 } `
  -Image ghcr.io/<you>/<repo>/dbp-platform:<40-char-commit-sha>
```

For the current cluster, create a separate `dbp_experiment` database in `test-postgres`, then run
the comparison against it so the 2-million-row demo database and original `postgres` PVC remain
untouched. The orchestrator removes
the compute taint for scenarios 1 and 2, applies it only for scenario 3, and removes it on exit.
It labels the chosen compute node `dbp/compute=true`; provide its hostname:

```powershell
kubectl -n dbp exec test-postgres-0 -c postgres -- createdb -U dbp dbp_experiment
.\scripts\run-experiment.ps1 -Scenarios @("scenario-1-none", "scenario-2-resources", "scenario-3-policies") `
  -Repeats 3 -Seed 42 -Rows 250000 -ChunkSize 25000 -Partitions 8 `
  -Image ghcr.io/<you>/<repo>/dbp-platform:<40-char-commit-sha> `
  -DatabaseHost test-postgres -DatabaseName dbp_experiment -ComputeNode k3s-node `
  -WslDistro Ubuntu -ApiUrl http://localhost:30080
```

The node label persists; the taint is removed even if a run fails. Each run uses the same seed and
workload size, and includes a discarded warm-up. Review the CSVs before drawing conclusions.

The run script performs real cluster deployments and database resets. Use it for short smoke
checks only until you are ready to run the full experiment. The resource derivation reads only
scenario 1 files and uses `kubectl top` pod samples whose timestamps fall between the stage's
database `started_at` and `finished_at` values. It writes a review-only suggestion file; it never
changes scenario manifests. The documented starting heuristic is CPU request=median, CPU
limit=1.75x p95, memory request=p95, and memory limit=1.35x observed maximum, rounded upward.

```powershell
python scripts/derive-resources.py results/scenario-1-none/run-1.csv `
  results/scenario-1-none/run-2.csv --output results/derived-resources.yaml
python scripts/summarize.py results --output results/summary.csv
```

Run scenario 1 first so later runs can include the duration-based CPU-limit proxy. Allow longer
scenario 1 jobs to collect several in-window samples per stage; stages shorter than the sampling
interval may have no usable samples and will be omitted from the derived suggestions.

### Placement troubleshooting

PostgreSQL's `dbp/db=true` node affinity and the `single-node` overlay's node selector are required
rules. A missing label can leave a pod Pending. For any Pending pod, run
`kubectl -n dbp describe pod <pod-name>` and inspect the Events at the bottom; also check
`kubectl get events -n dbp --sort-by=.lastTimestamp`. Topology spread is preferred (`ScheduleAnyway`)
so it does not block scheduling.

## Notes

- PostgreSQL keeps its StatefulSet PVC using the `local-path` StorageClass, with a 10Gi claim.
  The volume is backed by node-local disk on the node where K3s provisions it; pod restarts retain
  data, but losing that node or its disk makes the database unavailable. The volume is not ephemeral.
- Tasks claimed by a dead pod are returned to the queue after 5 minutes (`STALE_SECONDS`), up to 3 attempts.
