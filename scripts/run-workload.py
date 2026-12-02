#!/usr/bin/env python3
"""Create a deterministic dataset, submit Full pipeline, and wait for completion."""
import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
STAGES = {"validate", "clean", "dedupe", "stats", "anomaly", "sort", "report", "join"}


def request_json(url, method="GET", body=None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    for attempt in range(6):
        try:
            with urllib.request.urlopen(req, timeout=30) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            if exc.code not in {502, 503, 504} or attempt == 5:
                raise RuntimeError(f"{method} {url} returned {exc.code}: {detail}") from exc
        except urllib.error.URLError:
            if attempt == 5:
                raise
        time.sleep(min(2 * (attempt + 1), 10))


def parse_replica(value):
    name, separator, count = value.partition("=")
    if not separator or name not in STAGES:
        raise argparse.ArgumentTypeError("replica must be <stage>=<nonnegative-int>")
    try:
        count = int(count)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("replica count must be an integer") from exc
    if count < 0:
        raise argparse.ArgumentTypeError("replica count cannot be negative")
    return name, count


def collect_metrics(args, job_id):
    if not args.metrics_output:
        return None
    command = [sys.executable, str(ROOT / "scripts" / "collect-metrics.py"),
               "--api-url", args.api_url, "--job-id", str(job_id),
               "--output", str(Path(args.metrics_output).resolve()),
               "--scenario", args.scenario, "--seed", str(args.seed),
               "--row-count", str(args.rows), "--chunk-size", str(args.chunk_size),
               "--interval-seconds", str(args.metrics_interval_seconds)]
    if args.kubectl_bin:
        command += ["--kubectl-bin", args.kubectl_bin]
    for prefix_arg in args.kubectl_prefix_arg:
        command += ["--kubectl-prefix-arg", prefix_arg]
    if args.baseline_csv:
        command += ["--baseline-csv", args.baseline_csv]
    return subprocess.Popen(command, cwd=ROOT)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-url", default="http://localhost:30080", help="API root URL")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--chunk-size", type=int, default=2_000)
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--replica", action="append", type=parse_replica, default=[],
                        help="stage replica override, repeatable (example: --replica dedupe=4)")
    parser.add_argument("--kubectl-bin", help="kubectl path used for replica overrides and metrics")
    parser.add_argument("--kubectl-prefix-arg", action="append", default=[],
                        help="argument prepended to metrics kubectl command; repeatable")
    parser.add_argument("--job-id-file", help="write the submitted job ID here for experiment orchestration")
    parser.add_argument("--result-json", help="write the completed workload result as JSON")
    parser.add_argument("--metrics-output", help="also collect Kubernetes metrics to this CSV")
    parser.add_argument("--metrics-interval-seconds", type=int, choices=(5, 10), default=5)
    parser.add_argument("--baseline-csv", help="scenario-1 CSV used by the CPU-limit duration proxy")
    parser.add_argument("--scenario", choices=(
        "scenario-1-none", "scenario-2-resources", "scenario-3-policies",
        "scenario-3a-spread", "scenario-3b-plus-anti-affinity",
        "scenario-3c-plus-affinity", "scenario-3d-plus-taint",
        "distributed-workers", "single-node",
    ), default="scenario-1-none")
    parser.add_argument("--timeout-seconds", type=int, default=1800)
    parser.add_argument("--poll-seconds", type=float, default=2)
    args = parser.parse_args()
    if args.rows < 1 or not 1000 <= args.chunk_size <= 5_000_000 or not 1 <= args.partitions <= 256:
        parser.error("rows must be positive, chunk-size 1000..5000000, partitions 1..256")

    base = args.api_url.rstrip("/")
    try:
        active = request_json(f"{base}/api/scenario").get("scenario")
    except RuntimeError as exc:
        # Older deployed images predate scenario metadata; the experiment CLI still tags its CSV.
        if "returned 404:" not in str(exc):
            raise
        active = None
    if active and active != args.scenario:
        raise RuntimeError(f"selected {args.scenario}, but {active} is deployed; dataset was not changed")

    for stage, count in args.replica:
        kubectl = args.kubectl_bin or "kubectl"
        result = subprocess.run([kubectl, "-n", "dbp", "scale", f"deployment/{stage}",
                                 f"--replicas={count}"], check=False)
        if result.returncode:
            raise SystemExit(f"could not scale deployment/{stage}")

    dataset = request_json(f"{base}/api/dataset", "POST", {"rows": args.rows, "seed": args.seed})
    if dataset.get("status") != "completed":
        raise SystemExit(f"dataset setup did not complete: {dataset}")
    created = request_json(f"{base}/api/jobs", "POST", {
        "type": "full_pipeline",
        "scenario": args.scenario,
        "params": {"chunk_size": args.chunk_size, "partitions": args.partitions},
    })
    job_id = int(created["id"])
    if args.job_id_file:
        path = Path(args.job_id_file).resolve()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(str(job_id), encoding="utf-8")

    metrics_process = collect_metrics(args, job_id)
    started = time.monotonic()
    while True:
        job = request_json(f"{base}/api/jobs/{job_id}")
        if job["status"] in {"completed", "failed"}:
            break
        if time.monotonic() - started > args.timeout_seconds:
            if metrics_process:
                metrics_process.terminate()
            raise SystemExit(f"job {job_id} did not finish within {args.timeout_seconds}s")
        time.sleep(args.poll_seconds)

    started_at = job.get("created_at")
    finished_at = job.get("finished_at")
    duration = None
    if started_at and finished_at:
        start = datetime.fromisoformat(started_at.replace("Z", "+00:00"))
        finish = datetime.fromisoformat(finished_at.replace("Z", "+00:00"))
        duration = (finish - start).total_seconds()
    result = {
        "job_id": job_id, "status": job["status"], "seed": args.seed, "rows": args.rows,
        "chunk_size": args.chunk_size, "partitions": args.partitions,
        "created_at": started_at, "finished_at": finished_at,
        "end_to_end_seconds": duration,
        "throughput_rows_per_second": args.rows / duration if duration and duration > 0 else None,
        "tasks": job.get("tasks"), "completed_tasks": job.get("done"),
        "result": job.get("result"), "error": job.get("error"),
    }
    if args.result_json:
        result_path = Path(args.result_json).resolve()
        result_path.parent.mkdir(parents=True, exist_ok=True)
        result_path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    console_result = {key: value for key, value in result.items() if key != "result"}
    print(json.dumps(console_result, indent=2))
    if metrics_process:
        metrics_exit = metrics_process.wait(timeout=max(60, args.timeout_seconds))
        if metrics_exit:
            raise SystemExit(f"metrics collection failed with exit code {metrics_exit}")
    return 0 if job["status"] == "completed" else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        raise SystemExit(str(exc)) from exc
