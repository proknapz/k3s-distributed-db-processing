#!/usr/bin/env python3
"""Derive review-only stage resource suggestions from scenario-1 CSVs."""
import argparse
import csv
import math
from datetime import datetime
from pathlib import Path
from statistics import median


def parse_time(value):
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def percentile(values, quantile):
    """Linear-interpolated percentile, with an explicit empty result."""
    values = sorted(float(value) for value in values if value not in (None, ""))
    if not values:
        return None
    position = (len(values) - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return values[lower]
    return values[lower] + (values[upper] - values[lower]) * (position - lower)


def read_csv(path):
    with Path(path).open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def collect_stage_samples(paths):
    stages = {}
    for path in paths:
        rows = read_csv(path)
        run = next((row for row in rows if row.get("record_type") == "run"), None)
        if run and run.get("scenario") and run["scenario"] != "scenario-1-none":
            raise ValueError(f"resource derivation accepts scenario-1-none CSVs only: {path}")
        windows = {}
        for row in rows:
            if row.get("record_type") == "stage" and row.get("stage"):
                start, finish = parse_time(row.get("stage_started_at")), parse_time(row.get("stage_finished_at"))
                if start and finish:
                    windows[(row.get("job_id"), row["stage"])] = (start, finish)
        for row in rows:
            if row.get("record_type") != "pod_sample" or not row.get("stage"):
                continue
            window = windows.get((row.get("job_id"), row.get("stage")))
            timestamp = parse_time(row.get("sample_time"))
            if not window or not timestamp or not (window[0] <= timestamp <= window[1]):
                continue
            entry = stages.setdefault(row["stage"], {"cpu": [], "memory": []})
            if row.get("cpu_millicores"):
                entry["cpu"].append(float(row["cpu_millicores"]))
            if row.get("memory_bytes"):
                entry["memory"].append(float(row["memory_bytes"]))
    return stages


def round_up(value, quantum):
    return int(math.ceil(value / quantum) * quantum) if value else 0


def cpu_quantity(millicores):
    return f"{millicores}m"


def memory_quantity(byte_count):
    return f"{byte_count // (1024 * 1024)}Mi"


def derive(stages):
    results = {}
    for stage, samples in sorted(stages.items()):
        cpu = samples["cpu"]
        memory = samples["memory"]
        if not cpu or not memory:
            continue
        cpu_median, cpu_p95 = median(cpu), percentile(cpu, 0.95)
        memory_p95, memory_max = percentile(memory, 0.95), max(memory)
        results[stage] = {
            "cpu_median_m": cpu_median,
            "cpu_p95_m": cpu_p95,
            "memory_p95_bytes": memory_p95,
            "memory_max_bytes": memory_max,
            "cpu_request": cpu_quantity(max(50, round_up(cpu_median, 50))),
            "cpu_limit": cpu_quantity(max(100, round_up(cpu_p95 * 1.75, 100))),
            "memory_request": memory_quantity(max(64 * 1024**2, round_up(memory_p95, 64 * 1024**2))),
            "memory_limit": memory_quantity(max(128 * 1024**2, round_up(memory_max * 1.35, 64 * 1024**2))),
        }
    return results


def render_yaml(results, input_paths):
    lines = [
        "# REVIEW ONLY: generated from scenario-1 samples; not applied automatically.",
        "# Starting heuristic: CPU request=median, CPU limit=1.75x p95;",
        "# memory request=p95, memory limit=1.35x maximum observed, rounded upward.",
        "# Samples are joined to each stage's DB started_at/finished_at window.",
        "source_csvs:",
    ]
    lines.extend(f"  - {Path(path).as_posix()}" for path in input_paths)
    lines.append("stages:")
    for stage, data in results.items():
        lines.extend([
            f"  {stage}:",
            "    measured:",
            f"      cpu_median: {data['cpu_median_m']:.1f}m",
            f"      cpu_p95: {data['cpu_p95_m']:.1f}m",
            f"      memory_p95: {memory_quantity(int(data['memory_p95_bytes']))}",
            f"      memory_max: {memory_quantity(int(data['memory_max_bytes']))}",
            "    resources:",
            "      requests:",
            f"        cpu: {data['cpu_request']}",
            f"        memory: {data['memory_request']}",
            "      limits:",
            f"        cpu: {data['cpu_limit']}",
            f"        memory: {data['memory_limit']}",
            "    reason: Review heuristic only; confirm against repeat runs before applying.",
        ])
    if not results:
        lines.append("  {}  # no stage had both in-window pod CPU and memory samples")
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="+", help="scenario-1 run CSV files")
    parser.add_argument("--output", default="results/derived-resources.yaml")
    args = parser.parse_args()
    paths = [Path(path) for path in args.inputs]
    for path in paths:
        if not path.is_file():
            parser.error(f"input CSV does not exist: {path}")
    results = derive(collect_stage_samples(paths))
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(render_yaml(results, paths), encoding="utf-8")
    print(f"Wrote review-only resource suggestions for {len(results)} stages to {output}")
    return 0 if results else 1


if __name__ == "__main__":
    raise SystemExit(main())
