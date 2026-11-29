# Manual steps

These commands are for the operator to run on the existing cluster. The deploy script does not
change node labels, taints, cluster networking, or node configuration.

## Node labels for placement scenarios

Set the worker role on both worker nodes, the database role on the node that currently owns the
PostgreSQL local-path volume, and the compute role on the other worker:

```powershell
kubectl label node <worker-node-1> dbp/worker=true --overwrite
kubectl label node <worker-node-2> dbp/worker=true --overwrite
kubectl label node <postgres-volume-node> dbp/db=true --overwrite
kubectl label node <compute-node> dbp/compute=true --overwrite
```

For `scenario-3-policies`, taint only the compute worker. Do not put this taint on the PostgreSQL
volume node. Only the anomaly Deployment tolerates it; PostgreSQL is required on the db-labeled
node, and API/Redis do not tolerate the compute taint.

```powershell
kubectl taint node <compute-node> dedicated=compute:NoSchedule
kubectl get nodes --show-labels
kubectl describe node <compute-node>
```

To remove the experiment taint later:

```powershell
kubectl taint node <compute-node> dedicated=compute:NoSchedule-
```

For the `single-node` sizing overlay, `dbp/db=true` is the selector used to pin every application
pod to the database worker, keeping PostgreSQL with its node-local PVC.

## Registry credentials

The deploy script creates `postgres-credentials` on first deployment and keeps it on subsequent
runs. For a private GHCR package, pass a GitHub username and a PAT with `read:packages` using
`-RegistryUser` and `-RegistryToken`; the deploy script creates or updates `regcred`.

## Scheduling diagnosis

If a pod stays Pending, inspect it and its recent events:

```powershell
kubectl -n dbp describe pod <pod-name>
kubectl get events -n dbp --sort-by=.lastTimestamp
```

Check that required node labels exist and that the db role is not on the tainted compute node.
The spread rules use `ScheduleAnyway`; they prefer balance without blocking placement.
