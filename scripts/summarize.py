#!/usr/bin/env python3
"""Aggregate experiment run CSVs and compare scenario medians to scenario 1."""
import argparse
import csv
from collections import defaultdict
from pathlib import Path
from statistics import median


def numeric(value):
    try:
        return float(value) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


def read_run(path):
    with Path(path).open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    run = next((row for row in rows if row.get("record_type") == "run"), None)
    if not run:
        raise ValueError(f"no run record in {path}")
    scenario = run.get("scenario") or Path(path).parent.name
    metrics = {}
    for field, key in (("end_to_end_seconds", "end_to_end_seconds"),
                       ("throughput_rows_per_second", "throughput_rows_per_second"),
                       ("pending_seconds_total", "pending_seconds")):
        value = numeric(run.get(field))
        if value is not None:
            metrics[(key, "")] = value
    stage_rows = [row for row in rows if row.get("record_type") == "stage"]
    for row in stage_rows:
        value = numeric(row.get("stage_duration_seconds"))
        if value is not None:
            metrics[("stage_duration_seconds", row.get("stage", ""))] = value
    for record_type, field, metric in (("imbalance", "cpu_imbalance_millicores", "cpu_imbalance_millicores"),
                                       ("imbalance", "memory_imbalance_bytes", "memory_imbalance_bytes")):
        values = [numeric(row.get(field)) for row in rows if row.get("record_type") == record_type]
        values = [value for value in values if value is not None]
        if values:
            metrics[(metric, "")] = median(values)
    pods = [row for row in rows if row.get("record_type") == "pod"]
    if pods:
        metrics[("restarts", "")] = sum(numeric(row.get("restarts")) or 0 for row in pods)
        metrics[("oomkills", "")] = sum(numeric(row.get("oomkills")) or 0 for row in pods)
        metrics[("evictions", "")] = sum(numeric(row.get("evictions")) or 0 for row in pods)
        matches = sum(row.get("placement_match") == "match" for row in pods)
        metrics[("placement_match_rate_pct", "")] = 100 * matches / len(pods)
    if stage_rows:
        metrics[("pending_pod_count", "")] = numeric(run.get("pending_pod_count")) or 0
    return scenario, metrics


def aggregate(paths):
    groups = defaultdict(list)
    for path in paths:
        scenario, metrics = read_run(path)
        for key, value in metrics.items():
            groups[(scenario, *key)].append(value)
    output = []
    for (scenario, metric, stage), values in sorted(groups.items()):
        output.append({"scenario": scenario, "metric": metric, "stage": stage,
                       "median": median(values), "min": min(values), "max": max(values),
                       "runs": len(values)})
    return output


def comparison(rows):
    lookup = {(row["scenario"], row["metric"], row["stage"]): row["median"] for row in rows}
    scenarios = sorted({row["scenario"] for row in rows})
    baseline = "scenario-1-none"
    print("\nScenario comparison (median end-to-end time and throughput)")
    print(f"{'scenario':32} {'end-to-end s':>14} {'vs baseline':>13} {'rows/s':>14} {'vs baseline':>13}")
    base_time = lookup.get((baseline, "end_to_end_seconds", ""))
    base_rate = lookup.get((baseline, "throughput_rows_per_second", ""))
    for scenario in scenarios:
        elapsed = lookup.get((scenario, "end_to_end_seconds", ""))
        rate = lookup.get((scenario, "throughput_rows_per_second", ""))
        time_change = f"{(elapsed / base_time - 1) * 100:+.1f}%" if elapsed and base_time and scenario != baseline else "—"
        rate_change = f"{(rate / base_rate - 1) * 100:+.1f}%" if rate and base_rate and scenario != baseline else "—"
        print(f"{scenario:32} {elapsed if elapsed is not None else float('nan'):14.3f} {time_change:>13} "
              f"{rate if rate is not None else float('nan'):14.2f} {rate_change:>13}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", nargs="*", help="run CSVs or a results directory (searched recursively)")
    parser.add_argument("--output", default="results/summary.csv")
    args = parser.parse_args()
    paths = []
    for item in args.input or ["results"]:
        path = Path(item)
        if path.is_dir():
            paths.extend(sorted(path.rglob("run-*.csv")))
        elif path.is_file():
            paths.append(path)
        else:
            parser.error(f"input does not exist: {path}")
    if not paths:
        parser.error("no run-*.csv files found")
    try:
        rows = aggregate(paths)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=["scenario", "metric", "stage", "median", "min", "max", "runs"])
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} aggregate rows from {len(paths)} runs to {output}")
    comparison(rows)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
