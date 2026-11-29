# Decisions

## Scheduling and experiment terminology

- The scheduler is fixed to the default Kubernetes scheduler (`default-scheduler`) in every
  scenario. The project does not add a scheduler or tune scheduling performance. As specified for
  this project, default kube-scheduler scoring uses `LeastAllocated`; scenarios vary requests,
  limits, affinity, tolerations, and topology policies. Metrics will capture each pod's
  `spec.schedulerName` so this is verified per run.
- A **policy** is one setting, such as a resource request, affinity rule, taint, or toleration. A
  **scenario** is a named bundle of policies being compared.
- Scenario 1 omits CPU and memory requests/limits and placement policies as its baseline. Scenario
  2 adds resources only. Scenario 3 adds the placement policies. This is an intentional experiment
  baseline; the configured resource values below are not claimed to be optimal.

## Resource settings before measurement

Scenario 2 and 3 use the measured worker settings below where scenario 1 produced in-window
samples. `report` and `join` retain the initial placeholder because their stages were too short to
produce usable 5-second samples. API, PostgreSQL, and Redis settings remain initial values.

| Service | Replicas | CPU request | Memory request | CPU limit | Memory limit | Reason |
|---|---:|---:|---:|---:|---:|---|
| API | 1 | 100m | 128Mi | 500m | 512Mi | Preserve existing API allocation. |
| PostgreSQL | 1 | 500m | 512Mi | 2 | 1536Mi | Preserve existing database allocation. |
| Redis | 1 | 100m | 128Mi | 500m | 256Mi | Small initial allocation for transient notifications; not measured. |
| validate | 1 | 50m | 64Mi | 100m | 128Mi | Scenario 1 median/p95/max: 1m/2m/11Mi; rounded by the documented heuristic. |
| clean | 1 | 50m | 64Mi | 100m | 128Mi | Scenario 1 median/p95/max: 2m/2m/11Mi; rounded by the documented heuristic. |
| dedupe | 1 | 50m | 64Mi | 100m | 128Mi | Scenario 1 median/p95/max: 1m/2m/11Mi; rounded by the documented heuristic. |
| stats | 1 | 50m | 64Mi | 100m | 128Mi | Scenario 1 median/p95/max: 1m/1m/12Mi; rounded by the documented heuristic. |
| anomaly | 1 | 50m | 64Mi | 100m | 128Mi | Scenario 1 median/p95/max: 16m/28.9m/11Mi; rounded by the documented heuristic. |
| sort | 1 | 50m | 64Mi | 100m | 128Mi | Scenario 1 median/p95/max: 1m/2.6m/19Mi; rounded by the documented heuristic. |
| report | 1 | 500m | 256Mi | 1 | 1Gi | No usable in-window samples at the 5-second sampling interval; retain placeholder. |
| join | 1 | 500m | 256Mi | 1 | 1Gi | No usable in-window samples at the 5-second sampling interval; retain placeholder. |

Scenario 1 intentionally omits CPU and memory resources; the values above are applied only in
resource-enabled overlays. The measured worker heuristic was reviewed and applied to six stages.
The API, PostgreSQL, Redis, and two unsampled stages keep their documented initial values.

### Measured resource derivation

| Stage | CPU median / p95; memory p95 / max | Chosen request / limit | Reason |
|---|---|---|---|
| validate | 1m / 2m / 11Mi | 50m / 64Mi; 100m / 128Mi | Rounded heuristic from three repeats. |
| clean | 2m / 2m / 11Mi | 50m / 64Mi; 100m / 128Mi | Rounded heuristic from three repeats. |
| dedupe | 1m / 2m / 11Mi | 50m / 64Mi; 100m / 128Mi | Rounded heuristic from three repeats. |
| stats | 1m / 1m / 12Mi | 50m / 64Mi; 100m / 128Mi | Rounded heuristic from three repeats. |
| anomaly | 16m / 28.9m / 11Mi | 50m / 64Mi; 100m / 128Mi | Rounded heuristic from three repeats. |
| sort | 1m / 2.6m / 19Mi | 50m / 64Mi; 100m / 128Mi | Rounded heuristic from three repeats. |
| report | no in-window samples | unchanged placeholder | Stage was shorter than the sample interval. |
| join | no in-window samples | unchanged placeholder | Stage was shorter than the sample interval. |

The derivation tool joins each stage's pod `kubectl top` samples to the stage's database
`started_at`/`finished_at` window. Its documented starting heuristic is CPU request approximately
the observed median, CPU limit 1.75x p95, memory request p95, and memory limit 1.35x observed
maximum. Values round upward to clean increments. This is a measurement-based heuristic, not an
optimum; output remains a review-only suggestion and does not patch any scenario. Short stages
may have no in-window sample at a 5–10 second sampling interval, so use sufficiently long scenario
1 runs and repeats before selecting values.

## Data and handoff

- PostgreSQL remains the system of record for input data, stage outputs, job/stage state, and task
  claims. When Redis handoff is enabled in Step 8, Redis carries notifications only; it does not
  store data or decide claims. Workers retain periodic PostgreSQL polling as the correctness
  fallback.
- PostgreSQL keeps its existing `local-path` PVC. The StatefulSet requests 10Gi and the data stays
  on the node-local disk selected for that volume; it is not moved to ephemeral storage.
- API dataset setup is deterministic for a supplied seed and happens before stage tasks are
  submitted. A processing job creates its full stage/task plan in PostgreSQL at submission time.

## Placement assumptions and rationale

- The existing database-volume node receives `dbp/db=true`; both workers receive `dbp/worker=true`;
  the designated compute worker receives `dbp/compute=true` and the optional
  `dedicated=compute:NoSchedule` taint. Operators run these commands from
  [MANUAL-STEPS.md](MANUAL-STEPS.md); deploy scripts do not mutate nodes.
- PostgreSQL requires the database node label to keep its StatefulSet with the local PVC. Other
  affinity rules are preferred so two workers do not make avoidable Pending pods.
- Validate and clean prefer the PostgreSQL node to reduce database I/O distance. Dedupe and sort
  prefer separate nodes. Anomaly prefers compute, prefers not to share PostgreSQL's node, and is
  the only service tolerating the compute taint. Dedupe and anomaly use `maxSkew: 1` with
  `ScheduleAnyway` to encourage spread without blocking placement.
- The single-node sizing overlay pins all application pods to the database worker so its dataset
  and measurements share one worker's CPU and memory.

## Known measurement factors

- Cross-node database traffic travels over Tailscale. Its latency adds a factor to stage duration
  and throughput results; it is part of the current test environment.
- The local-path PVC is node-local. Loss of its node or disk makes PostgreSQL data unavailable.
- `kubectl top` provides sampled usage, not direct CPU throttling counters. The experiment tooling
  will report the requested duration-based CPU-limit proxy and identify it as a proxy.
