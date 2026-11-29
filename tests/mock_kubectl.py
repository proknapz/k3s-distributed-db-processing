"""Small synthetic kubectl adapter for local workload/CSV smoke tests only."""
import json
import sys
from datetime import datetime, timedelta, timezone


args = sys.argv[1:]
now = datetime.now(timezone.utc)
worker_one = {"dbp/worker": "true", "dbp/db": "true", "kubernetes.io/hostname": "worker-one"}
worker_two = {"dbp/worker": "true", "dbp/compute": "true", "kubernetes.io/hostname": "worker-two"}
nodes = [
    {"metadata": {"name": "worker-one", "labels": worker_one}},
    {"metadata": {"name": "worker-two", "labels": worker_two}},
]
services = {
    "api": ("component", "api", "worker-one"),
    "postgres": ("component", "postgres", "worker-one"),
    "redis": ("component", "redis", "worker-one"),
    "validate": ("stage", "validate", "worker-one"),
    "clean": ("stage", "clean", "worker-one"),
    "dedupe": ("stage", "dedupe", "worker-one"),
    "stats": ("stage", "stats", "worker-one"),
    "anomaly": ("stage", "anomaly", "worker-two"),
    "sort": ("stage", "sort", "worker-two"),
    "report": ("stage", "report", "worker-one"),
    "join": ("stage", "join", "worker-one"),
}
pods = []
for name, (label, value, node) in services.items():
    labels = {"app": "dbp", f"dbp/{label}": value}
    pods.append({
        "metadata": {"name": f"{name}-smoke", "labels": labels,
                     "creationTimestamp": (now - timedelta(seconds=2)).isoformat()},
        "spec": {"nodeName": node, "schedulerName": "default-scheduler",
                 "containers": [{"name": "worker" if label == "stage" else name,
                                 "resources": {"limits": {"cpu": "1", "memory": "1Gi"}}}]},
        "status": {"phase": "Running", "conditions": [{"type": "PodScheduled", "status": "True",
                                                            "lastTransitionTime": (now - timedelta(seconds=1)).isoformat()}],
                   "containerStatuses": [{"name": "worker", "restartCount": 0}]},
    })

if args[:2] == ["get", "nodes"]:
    print(json.dumps({"items": nodes}))
elif "get" in args and "pods" in args:
    print(json.dumps({"items": pods}))
elif "get" in args and "events" in args:
    print(json.dumps({"items": []}))
elif args[:2] == ["top", "pods"]:
    for name in services:
        cpu = "950m" if name == "anomaly" else "100m"
        print(f"{name}-smoke {cpu} 100Mi")
elif args[:2] == ["top", "nodes"]:
    print("worker-one 700m 2Gi")
    print("worker-two 600m 1536Mi")
else:
    print(f"unsupported mock kubectl args: {args}", file=sys.stderr)
    sys.exit(2)
