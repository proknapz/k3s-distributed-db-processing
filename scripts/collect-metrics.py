#!/usr/bin/env python3
"""Collect API stage timings and Kubernetes placement/usage samples into one CSV."""
import argparse
import csv
import json
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
TABLE = ROOT / "docs" / "PLACEMENT-POLICIES.md"
FIELDS = [
    "record_type", "scenario", "job_id", "seed", "row_count", "chunk_size", "task_count",
    "created_at", "finished_at", "end_to_end_seconds", "throughput_rows_per_second",
    "pending_pod_count", "pending_seconds_total", "stage", "stage_status",
    "stage_completed_tasks", "stage_total_tasks", "stage_started_at", "stage_finished_at",
    "stage_duration_seconds",
    "cpu_usage_at_limit", "cpu_throttling_proxy", "pod", "node", "scheduler_name",
    "scheduler_matches_default", "phase", "pending_seconds", "restarts", "oomkills", "evictions", "placement_match",
    "sample_time", "cpu_millicores", "memory_bytes", "cpu_imbalance_millicores",
    "memory_imbalance_bytes", "node_is_worker", "metrics_error",
]


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def api_json(url):
    try:
        with urllib.request.urlopen(url, timeout=10) as response:
            return json.loads(response.read().decode("utf-8"))
    except (urllib.error.URLError, TimeoutError) as exc:
        raise RuntimeError(f"API request failed: {exc}") from exc


def kubectl_json(binary, args):
    command = [binary] if isinstance(binary, str) else list(binary)
    result = subprocess.run([*command, *args], cwd=ROOT, capture_output=True, text=True, check=False)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or f"kubectl exited {result.returncode}")
    return json.loads(result.stdout)


def kubectl_text(binary, args):
    command = [binary] if isinstance(binary, str) else list(binary)
    result = subprocess.run([*command, *args], cwd=ROOT, capture_output=True, text=True, check=False)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or f"kubectl exited {result.returncode}")
    return result.stdout


def parse_policy_table():
    header, rows = None, {}
    for line in TABLE.read_text(encoding="utf-8").splitlines():
        if not line.strip().startswith("|"):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if cells and cells[0].lower() == "service":
            header = [cell.lower() for cell in cells]
            continue
        if not header or not cells or set(cells[0]) <= {"-", ":"}:
            continue
        if len(cells) == len(header):
            rows[cells[0]] = dict(zip(header, cells))
    if not rows:
        raise RuntimeError(f"No service rows found in {TABLE}")
    return rows


def policy_json(cell):
    if cell.lower().startswith("none, because "):
        return []
    return json.loads(cell.strip().strip("`").strip())


def cpu_millicores(quantity):
    text = str(quantity).strip()
    if text.endswith("m"):
        return float(text[:-1])
    if text.endswith("u"):
        return float(text[:-1]) / 1000
    if text.endswith("n"):
        return float(text[:-1]) / 1_000_000
    return float(text) * 1000


def memory_bytes(quantity):
    text = str(quantity).strip()
    match = re.fullmatch(r"([0-9.]+)([A-Za-z]*)", text)
    if not match:
        raise ValueError(f"invalid Kubernetes memory quantity: {text}")
    value, suffix = float(match.group(1)), match.group(2)
    factors = {"": 1, "Ki": 1024, "Mi": 1024**2, "Gi": 1024**3,
               "Ti": 1024**4, "K": 1000, "M": 1000**2, "G": 1000**3, "T": 1000**4}
    if suffix not in factors:
        raise ValueError(f"unsupported Kubernetes memory unit: {suffix}")
    return int(value * factors[suffix])


def top_map(text, memory=False):
    results = {}
    lines = text.splitlines()
    header = next((line.split() for line in lines
                   if line.split() and line.split()[0].upper() in {"NAME", "POD"}), None)
    if header:
        cpu_index = next((i for i, column in enumerate(header)
                          if column.upper().startswith("CPU(") and "%" not in column), 1)
        memory_index = next((i for i, column in enumerate(header)
                             if column.upper().startswith("MEMORY(") and "%" not in column), 2)
    else:
        first_row = next((line.split() for line in lines if line.split()), [])
        cpu_index = 1
        memory_index = 3 if len(first_row) >= 5 else 2
    for line in lines:
        columns = line.split()
        if not columns or columns[0].upper() in {"NAME", "POD"}:
            continue
        if len(columns) <= max(cpu_index, memory_index):
            continue
        name, cpu, memory_value = columns[0], columns[cpu_index], columns[memory_index]
        results[name] = {"cpu": cpu_millicores(cpu), "memory": memory_bytes(memory_value)}
    return results


def labels_for(obj):
    return obj.get("metadata", {}).get("labels", {}) or {}


def selector_matches(labels, selector):
    return all(labels.get(key) == value for key, value in selector.items())


def expression_matches(labels, expression):
    key = expression["key"]
    operator = expression["operator"]
    values = expression.get("values", [])
    value = labels.get(key)
    if operator == "In":
        return value in values
    if operator == "NotIn":
        return value is None or value not in values
    if operator == "Exists":
        return value is not None
    if operator == "DoesNotExist":
        return value is None
    if operator in {"Gt", "Lt"}:
        try:
            return int(value) > int(values[0]) if operator == "Gt" else int(value) < int(values[0])
        except (TypeError, ValueError, IndexError):
            return False
    return False


def service_for_pod(pod):
    labels = labels_for(pod)
    return labels.get("dbp/stage") or labels.get("dbp/component") or "unknown"


def same_domain(left_node, right_node, topology_key, node_index):
    left = node_index.get(left_node, {}).get("metadata", {}).get("labels", {})
    right = node_index.get(right_node, {}).get("metadata", {}).get("labels", {})
    return bool(left.get(topology_key)) and left.get(topology_key) == right.get(topology_key)


def tolerates_taint(tolerations, taint):
    if taint.get("effect") not in {"NoSchedule", "NoExecute"}:
        return True
    for toleration in tolerations:
        if toleration.get("effect") not in {None, "", taint.get("effect")}:
            continue
        operator = toleration.get("operator", "Equal")
        if operator == "Exists":
            if toleration.get("key", "") in {"", taint.get("key", "")}:
                return True
        elif (operator == "Equal" and toleration.get("key") == taint.get("key")
              and toleration.get("value", "") == taint.get("value", "")):
            return True
    return False


def placement_matches(pod, pods, nodes, policy_rows):
    if not pod.get("spec", {}).get("nodeName"):
        return "mismatch"
    service = service_for_pod(pod)
    row = policy_rows.get(service)
    if not row:
        return "mismatch"
    node_name = pod["spec"]["nodeName"]
    node_index = {item["metadata"]["name"]: item for item in nodes}
    node = node_index.get(node_name)
    if not node:
        return "mismatch"
    labels = node.get("metadata", {}).get("labels", {})
    checks = []
    for rule in policy_json(row["node affinity"]):
        okay = expression_matches(labels, rule)
        checks.append(okay)

    pod_labels = labels_for(pod)
    for rule in policy_json(row["pod affinity"]):
        matches = [other for other in pods if other is not pod and
                   selector_matches(labels_for(other), rule["selector"]) and
                   same_domain(node_name, other.get("spec", {}).get("nodeName", ""),
                               rule["topologyKey"], node_index)]
        checks.append(bool(matches))
    for rule in policy_json(row["pod anti-affinity"]):
        matches = [other for other in pods if other is not pod and
                   selector_matches(labels_for(other), rule["selector"]) and
                   same_domain(node_name, other.get("spec", {}).get("nodeName", ""),
                               rule["topologyKey"], node_index)]
        checks.append(not matches)
    allowed_taints = policy_json(row["toleration"])
    for taint in node.get("spec", {}).get("taints", []):
        checks.append(tolerates_taint(allowed_taints, taint))
    for rule in policy_json(row["topology spread"]):
        matching = [other for other in pods if selector_matches(labels_for(other), rule["selector"])
                    and other.get("spec", {}).get("nodeName")]
        counts = {}
        for other in matching:
            other_node = node_index.get(other["spec"]["nodeName"], {})
            domain = other_node.get("metadata", {}).get("labels", {}).get(rule["topologyKey"])
            if domain:
                counts[domain] = counts.get(domain, 0) + 1
        if counts:
            checks.append(max(counts.values()) - min(counts.values()) <= int(rule["maxSkew"]))
    return "match" if all(checks) else "mismatch"


def scheduled_time(pod):
    for condition in pod.get("status", {}).get("conditions", []):
        if condition.get("type") == "PodScheduled" and condition.get("status") == "True":
            return condition.get("lastTransitionTime")
    return None


def seconds_between(start, finish):
    if not start or not finish:
        return None
    a = datetime.fromisoformat(start.replace("Z", "+00:00"))
    b = datetime.fromisoformat(finish.replace("Z", "+00:00"))
    return max(0.0, (b - a).total_seconds())


def parse_events(items):
    counts = {}
    for event in items:
        name = event.get("involvedObject", {}).get("name")
        reason = event.get("reason")
        if not name:
            continue
        row = counts.setdefault(name, {"oomkills": 0, "evictions": 0})
        count = int(event.get("count") or event.get("series", {}).get("count") or 1)
        if reason in {"OOMKilling", "OOMKilled"}:
            row["oomkills"] += count
        if reason == "Evicted":
            row["evictions"] += count
    return counts


def pod_oomkills(pod, event_count):
    if event_count:
        return event_count
    return sum(1 for status in pod.get("status", {}).get("containerStatuses", [])
               if status.get("lastState", {}).get("terminated", {}).get("reason") == "OOMKilled")


def pod_cpu_limit(pod):
    total = 0.0
    found = False
    for container in pod.get("spec", {}).get("containers", []):
        quantity = container.get("resources", {}).get("limits", {}).get("cpu")
        if quantity is not None:
            total += cpu_millicores(quantity)
            found = True
    return total if found else None


def baseline_durations(path):
    if not path:
        return {}
    results = {}
    with Path(path).open(newline="", encoding="utf-8-sig") as handle:
        for row in csv.DictReader(handle):
            if row.get("record_type") == "stage" and row.get("stage") and row.get("stage_duration_seconds"):
                results[row["stage"]] = float(row["stage_duration_seconds"])
    return results


def get_job_id(args):
    if args.job_id is not None:
        return args.job_id
    if not args.job_id_file:
        raise ValueError("provide --job-id or --job-id-file")
    file_path = Path(args.job_id_file)
    deadline = time.monotonic() + args.wait_seconds
    while time.monotonic() < deadline:
        if file_path.exists():
            return int(file_path.read_text(encoding="utf-8").strip())
        time.sleep(0.5)
    raise TimeoutError(f"timed out waiting for job ID file: {file_path}")


def sample_cluster(binary, namespace, sample_time):
    errors = []
    try:
        pods = kubectl_json(binary, ["-n", namespace, "get", "pods", "-o", "json"]).get("items", [])
    except Exception as exc:
        pods = []
        errors.append(f"pods: {exc}")
    try:
        nodes = kubectl_json(binary, ["get", "nodes", "-o", "json"]).get("items", [])
    except Exception as exc:
        nodes = []
        errors.append(f"nodes: {exc}")
    try:
        events = kubectl_json(binary, ["-n", namespace, "get", "events", "-o", "json"]).get("items", [])
    except Exception as exc:
        events = []
        errors.append(f"events: {exc}")
    try:
        pod_top = top_map(kubectl_text(binary, ["top", "pods", "-n", namespace, "--no-headers"]))
    except Exception as exc:
        pod_top = {}
        errors.append(f"top_pods: {exc}")
    try:
        node_top = top_map(kubectl_text(binary, ["top", "nodes", "--no-headers"]))
    except Exception as exc:
        node_top = {}
        errors.append(f"top_nodes: {exc}")
    return {"time": sample_time, "pods": pods, "nodes": nodes, "events": events,
            "pod_top": pod_top, "node_top": node_top, "error": "; ".join(errors)}


def make_row(record_type, **values):
    row = {field: "" for field in FIELDS}
    row["record_type"] = record_type
    row.update(values)
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-url", default="http://localhost:30080")
    parser.add_argument("--job-id", type=int)
    parser.add_argument("--job-id-file")
    parser.add_argument("--wait-seconds", type=int, default=600)
    parser.add_argument("--output", required=True)
    parser.add_argument("--scenario", default="unknown")
    parser.add_argument("--seed", type=int)
    parser.add_argument("--row-count", type=int)
    parser.add_argument("--chunk-size", type=int)
    parser.add_argument("--interval-seconds", type=int, choices=(5, 10), default=5)
    parser.add_argument("--namespace", default="dbp")
    parser.add_argument("--kubectl-bin", default="kubectl")
    parser.add_argument("--kubectl-prefix-arg", action="append", default=[],
                        help="prepend an argument to kubectl-bin; repeatable for test adapters")
    parser.add_argument("--baseline-csv")
    args = parser.parse_args()

    job_id = get_job_id(args)
    kubectl_command = [args.kubectl_bin, *args.kubectl_prefix_arg]
    base = args.api_url.rstrip("/")
    job_url = f"{base}/api/jobs/{job_id}"
    policies = parse_policy_table()
    snapshots = []
    job = api_json(job_url)
    next_sample = 0.0
    while job["status"] not in {"completed", "failed"}:
        now = time.monotonic()
        if now >= next_sample:
            snapshots.append(sample_cluster(kubectl_command, args.namespace, now_iso()))
            next_sample = now + args.interval_seconds
        job = api_json(job_url)
        if job["status"] not in {"completed", "failed"}:
            time.sleep(min(1.0, max(0.05, next_sample - time.monotonic())))
    if not snapshots:
        snapshots.append(sample_cluster(kubectl_command, args.namespace, now_iso()))
    snapshots.append(sample_cluster(kubectl_command, args.namespace, now_iso()))

    try:
        nodes = kubectl_json(kubectl_command, ["get", "nodes", "-o", "json"]).get("items", [])
    except Exception:
        nodes = snapshots[-1]["nodes"]
    try:
        current_pods = kubectl_json(kubectl_command, ["-n", args.namespace, "get", "pods", "-o", "json"]).get("items", [])
    except Exception:
        current_pods = snapshots[-1]["pods"]
    try:
        current_events = kubectl_json(kubectl_command, ["-n", args.namespace, "get", "events", "-o", "json"]).get("items", [])
    except Exception:
        current_events = snapshots[-1]["events"]
    events_by_pod = parse_events(current_events)
    node_index = {node["metadata"]["name"]: node for node in nodes}
    node_labels = {name: item.get("metadata", {}).get("labels", {}) for name, item in node_index.items()}

    created = job.get("created_at")
    finished = job.get("finished_at")
    end_to_end = seconds_between(created, finished)
    rows = args.row_count
    throughput = rows / end_to_end if rows is not None and end_to_end and end_to_end > 0 else None
    pod_summaries = {}
    for pod in current_pods:
        meta = pod.get("metadata", {})
        name = meta.get("name", "")
        status = pod.get("status", {})
        phase = status.get("phase", "Unknown")
        scheduled = scheduled_time(pod)
        pending_elapsed = seconds_between(meta.get("creationTimestamp"), scheduled or now_iso())
        containers = status.get("containerStatuses", [])
        restarts = sum(int(container.get("restartCount", 0)) for container in containers)
        event_metrics = events_by_pod.get(name, {})
        oomkills = pod_oomkills(pod, event_metrics.get("oomkills", 0))
        evictions = event_metrics.get("evictions", 0) + int(status.get("reason") == "Evicted")
        pod_summaries[name] = {"pod": pod, "phase": phase, "pending_seconds": pending_elapsed,
                               "restarts": restarts, "oomkills": oomkills, "evictions": evictions,
                               "match": placement_matches(pod, current_pods, nodes, policies)}

    total_pending_seconds = sum(item["pending_seconds"] or 0 for item in pod_summaries.values())
    pending_seen = {pod.get("metadata", {}).get("name") for snap in snapshots for pod in snap["pods"]
                    if pod.get("status", {}).get("phase") == "Pending"}
    pending_count = len(pending_seen | {name for name, item in pod_summaries.items() if item["phase"] == "Pending"})
    baseline = baseline_durations(args.baseline_csv)
    output_rows = [make_row("run", scenario=args.scenario, job_id=job_id, seed=args.seed,
                            row_count=rows, chunk_size=args.chunk_size, task_count=job.get("tasks"),
                            created_at=created, finished_at=finished,
                            end_to_end_seconds=end_to_end, throughput_rows_per_second=throughput,
                            pending_pod_count=pending_count, pending_seconds_total=total_pending_seconds,
                            metrics_error="; ".join(sorted({snap["error"] for snap in snapshots if snap["error"]}))) ]

    stage_at_limit = {}
    for snapshot in snapshots:
        top = snapshot["pod_top"]
        for pod_name, usage in top.items():
            info = pod_summaries.get(pod_name)
            if not info:
                continue
            pod = info["pod"]
            stage = service_for_pod(pod)
            limit = pod_cpu_limit(pod)
            if limit and usage["cpu"] >= limit * 0.95:
                stage_at_limit[stage] = True

    for stage in job.get("stages", []):
        name = stage["stage"]
        duration = stage.get("duration_s")
        cpu_at_limit = stage_at_limit.get(name)
        base_duration = baseline.get(name)
        ratio = duration / base_duration if cpu_at_limit and duration and base_duration else None
        output_rows.append(make_row("stage", scenario=args.scenario, job_id=job_id,
                                    stage=name, stage_status=stage.get("status"),
                                    stage_completed_tasks=stage.get("completed_tasks"),
                                    stage_total_tasks=stage.get("total_tasks"),
                                    stage_started_at=stage.get("started_at"),
                                    stage_finished_at=stage.get("finished_at"),
                                    stage_duration_seconds=duration,
                                    cpu_usage_at_limit=("true" if cpu_at_limit else "false")
                                    if cpu_at_limit is not None else "",
                                    cpu_throttling_proxy=ratio))

    for name, info in pod_summaries.items():
        pod = info["pod"]
        meta = pod.get("metadata", {})
        spec = pod.get("spec", {})
        output_rows.append(make_row("pod", scenario=args.scenario, job_id=job_id,
                                    stage=service_for_pod(pod), pod=name,
                                    node=spec.get("nodeName"), scheduler_name=spec.get("schedulerName") or "(unset)",
                                    scheduler_matches_default=("true" if spec.get("schedulerName") == "default-scheduler" else "false"),
                                    phase=info["phase"], pending_seconds=info["pending_seconds"],
                                    restarts=info["restarts"], oomkills=info["oomkills"],
                                    evictions=info["evictions"], placement_match=info["match"]))

    pod_nodes = {name: info["pod"].get("spec", {}).get("nodeName")
                 for name, info in pod_summaries.items()}
    for name, counts in events_by_pod.items():
        if name in pod_summaries:
            continue
        output_rows.append(make_row("pod", scenario=args.scenario, job_id=job_id, pod=name,
                                    phase="Unknown", restarts="", oomkills=counts["oomkills"],
                                    evictions=counts["evictions"], placement_match="mismatch"))

    for snapshot in snapshots:
        sample_time = snapshot["time"]
        stage_lookup = {name: service_for_pod(info["pod"]) for name, info in pod_summaries.items()}
        for pod_name, usage in snapshot["pod_top"].items():
            output_rows.append(make_row("pod_sample", scenario=args.scenario, job_id=job_id,
                                        stage=stage_lookup.get(pod_name, "unknown"), pod=pod_name,
                                        node=pod_nodes.get(pod_name), sample_time=sample_time,
                                        cpu_millicores=usage["cpu"],
                                        memory_bytes=usage["memory"]))
        for node_name, usage in snapshot["node_top"].items():
            output_rows.append(make_row("node_sample", scenario=args.scenario, job_id=job_id,
                                        node=node_name, sample_time=sample_time,
                                        node_is_worker=("true" if node_labels.get(node_name, {}).get("dbp/worker") == "true" else "false"),
                                        cpu_millicores=usage["cpu"], memory_bytes=usage["memory"]))
        worker_usages = [snapshot["node_top"][name] for name, labels in node_labels.items()
                         if labels.get("dbp/worker") == "true" and name in snapshot["node_top"]]
        if worker_usages:
            cpu_imbalance = max(item["cpu"] for item in worker_usages) - min(item["cpu"] for item in worker_usages)
            mem_imbalance = max(item["memory"] for item in worker_usages) - min(item["memory"] for item in worker_usages)
            output_rows.append(make_row("imbalance", scenario=args.scenario, job_id=job_id,
                                        sample_time=sample_time, cpu_imbalance_millicores=cpu_imbalance,
                                        memory_imbalance_bytes=mem_imbalance))

    out = Path(args.output).resolve()
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(output_rows)
    print(f"Wrote {len(output_rows)} metric rows to {out}")
    return 0 if job["status"] == "completed" else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, ValueError, KeyError, TimeoutError) as exc:
        raise SystemExit(str(exc)) from exc
