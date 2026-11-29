import csv
import importlib.util
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def load_script(filename):
    spec = importlib.util.spec_from_file_location(filename.replace("-", "_").replace(".", "_"),
                                                  ROOT / "scripts" / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


derive = load_script("derive-resources.py")
summarize = load_script("summarize.py")


class Step7ToolTests(unittest.TestCase):
    def test_resource_heuristic_uses_measured_samples_and_rounds_up(self):
        result = derive.derive({"clean": {"cpu": [80, 100, 120, 200],
                                           "memory": [64 * 1024**2, 80 * 1024**2, 96 * 1024**2]}})
        self.assertEqual(result["clean"]["cpu_median_m"], 110)
        self.assertEqual(result["clean"]["cpu_request"], "150m")
        self.assertEqual(result["clean"]["cpu_limit"], "400m")
        self.assertEqual(result["clean"]["memory_request"], "128Mi")
        self.assertEqual(result["clean"]["memory_limit"], "192Mi")

    def test_stage_samples_join_to_database_window(self):
        fields = ["record_type", "scenario", "job_id", "stage", "stage_started_at",
                  "stage_finished_at", "sample_time", "cpu_millicores", "memory_bytes"]
        rows = [
            {"record_type": "stage", "job_id": "7", "stage": "clean",
             "stage_started_at": "2026-01-01T00:00:00+00:00",
             "stage_finished_at": "2026-01-01T00:00:10+00:00"},
            {"record_type": "pod_sample", "job_id": "7", "stage": "clean",
             "sample_time": "2026-01-01T00:00:05+00:00", "cpu_millicores": "125",
             "memory_bytes": "83886080"},
            {"record_type": "pod_sample", "job_id": "7", "stage": "clean",
             "sample_time": "2026-01-01T00:00:11+00:00", "cpu_millicores": "900",
             "memory_bytes": "999999999"},
        ]
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "run-1.csv"
            with path.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=fields)
                writer.writeheader()
                writer.writerows(rows)
            samples = derive.collect_stage_samples([path])
        self.assertEqual(samples["clean"]["cpu"], [125.0])
        self.assertEqual(samples["clean"]["memory"], [83886080.0])

    def test_resource_derivation_rejects_nonbaseline_runs(self):
        fields = ["record_type", "scenario"]
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "run-1.csv"
            with path.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=fields)
                writer.writeheader()
                writer.writerow({"record_type": "run", "scenario": "scenario-3-policies"})
            with self.assertRaises(ValueError):
                derive.collect_stage_samples([path])

    def test_summary_aggregates_repeats_and_placement_rate(self):
        fields = ["record_type", "scenario", "end_to_end_seconds", "throughput_rows_per_second",
                  "pending_seconds_total", "stage", "stage_duration_seconds",
                  "restarts", "oomkills", "evictions", "placement_match"]
        paths = []
        with tempfile.TemporaryDirectory() as temp:
            for index, elapsed in enumerate((10, 14), start=1):
                path = Path(temp) / f"run-{index}.csv"
                rows = [
                    {"record_type": "run", "scenario": "scenario-1-none",
                     "end_to_end_seconds": str(elapsed), "throughput_rows_per_second": "100",
                     "pending_seconds_total": "2"},
                    {"record_type": "stage", "scenario": "scenario-1-none", "stage": "clean",
                     "stage_duration_seconds": str(elapsed / 2)},
                    {"record_type": "pod", "scenario": "scenario-1-none", "restarts": "0",
                     "oomkills": "0", "evictions": "0", "placement_match": "match"},
                    {"record_type": "pod", "scenario": "scenario-1-none", "restarts": "1",
                     "oomkills": "0", "evictions": "0", "placement_match": "mismatch"},
                ]
                with path.open("w", newline="", encoding="utf-8") as handle:
                    writer = csv.DictWriter(handle, fieldnames=fields)
                    writer.writeheader()
                    writer.writerows(rows)
                paths.append(path)
            rows = summarize.aggregate(paths)
        values = {(row["metric"], row["stage"]): row for row in rows}
        self.assertEqual(values[("end_to_end_seconds", "")]["median"], 12)
        self.assertEqual(values[("end_to_end_seconds", "")]["min"], 10)
        self.assertEqual(values[("stage_duration_seconds", "clean")]["max"], 7)
        self.assertEqual(values[("placement_match_rate_pct", "")]["median"], 50)


if __name__ == "__main__":
    unittest.main()
