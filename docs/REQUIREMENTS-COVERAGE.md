# Project requirements coverage

This checklist maps the supplied CS 6343 project brief to the repository. The final report and
presentation are intentionally left for the student to prepare.

## Project scope

- **Container workflow:** Implemented as a PostgreSQL-backed data-processing pipeline with separate
  Kubernetes Deployments for validate, clean, dedupe, stats, anomaly detection, sort, report, and
  join. Dataset setup and a seeded multi-stage job provide repeatable workloads.
- **Cross-machine Kubernetes:** K3s and Tailscale setup instructions cover a control plane and
  workers on separate machines. The intended compute workers are `k3s-node` and
  `laptop-r10q787a`. At the latest live check, `k3s-node` was Ready and `laptop-r10q787a` was
  NotReady, so the full cross-worker rollout could not be validated in this session.
- **Resource and placement comparison:** The overlays define a no-allocation baseline, a
  resource-only scenario, and resource plus placement scenarios. Policies include resource
  requests and limits, node and pod affinity, anti-affinity, topology spread, taints, and
  tolerations. The default Kubernetes scheduler is used throughout.
- **Scenario selection in the website:** The job form has an allocation-scenario selector and
  records the selected scenario with each job. The API refuses a run if the selected scenario is
  not the one currently deployed. Changing Kubernetes scheduling policies requires deploying the
  corresponding overlay first; the unauthenticated web app does not receive permission to mutate
  cluster Deployments.
- **LLM use and manual work:** `LLM-REFLECTION-NOTES.md`, `MANUAL-STEPS.md`, node setup notes, and
  the debugging report provide source material for the required discussion of LLM interactions,
  manual steps, and learning. The reflection notes are a draft for the student to personalize.

## Measurement status

Three baseline runs are present under `results/scenario-1-none/`. The controlled comparison for
the resource-only and placement scenarios is incomplete: the remote laptop node was NotReady and
eligible worker capacity was insufficient for several required-affinity pods. No comparative
conclusion should be drawn until those scenarios have successful repeated runs. The interrupted
attempt is not recorded as a result. The original demo database remains selected; experiment runs
use the separate `dbp_experiment` database.

After both intended worker nodes are Ready and have enough allocatable CPU, rerun the measured
comparison with a commit-SHA image:

```powershell
kubectl get nodes -o wide
.\scripts\run-experiment.ps1 -Scenarios @("scenario-2-resources", "scenario-3-policies") `
  -Repeats 3 -Seed 42 -Rows 1000000 -ChunkSize 50000 -Partitions 16 `
  -Image ghcr.io/<you>/<repo>/dbp-platform:<40-char-commit-sha> `
  -DatabaseHost test-postgres -DatabaseName dbp_experiment -ComputeNode k3s-node `
  -WslDistro Ubuntu -ApiUrl http://localhost:30080
```

Then run `scripts/summarize.py` and document medians, spread, node placement, and limitations before
making claims about the effect of allocation policies. The project brief also requires a report
and slides; those deliverables are intentionally not created here.
