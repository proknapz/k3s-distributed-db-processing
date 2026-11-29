import importlib.util
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def load_script(name):
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), ROOT / "scripts" / name)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


metrics = load_script("collect-metrics.py")
workload = load_script("run-workload.py")


class ExperimentScriptTests(unittest.TestCase):
    def test_kubernetes_quantity_parsing(self):
        self.assertEqual(metrics.cpu_millicores("250m"), 250)
        self.assertEqual(metrics.cpu_millicores("1"), 1000)
        self.assertEqual(metrics.memory_bytes("2Gi"), 2 * 1024**3)
        self.assertEqual(metrics.memory_bytes("512Mi"), 512 * 1024**2)

    def test_top_samples_parse_pod_and_node_rows(self):
        rows = metrics.top_map("validate-abc 125m 64Mi\napi-123 1 512Mi")
        self.assertEqual(rows["validate-abc"]["cpu"], 125)
        self.assertEqual(rows["api-123"]["memory"], 512 * 1024**2)

    def test_replica_argument_is_stage_scoped(self):
        self.assertEqual(workload.parse_replica("dedupe=4"), ("dedupe", 4))
        with self.assertRaises(Exception):
            workload.parse_replica("worker=4")

    def test_placement_uses_documented_node_affinity(self):
        policies = metrics.parse_policy_table()
        pod = {"metadata": {"labels": {"app": "dbp", "dbp/stage": "stats"}},
               "spec": {"nodeName": "worker-a"}}
        nodes = [{"metadata": {"name": "worker-a", "labels": {"dbp/worker": "true",
                                                                     "kubernetes.io/hostname": "worker-a"}}}]
        self.assertEqual(metrics.placement_matches(pod, [pod], nodes, policies), "match")
        nodes[0]["metadata"]["labels"].pop("dbp/worker")
        self.assertEqual(metrics.placement_matches(pod, [pod], nodes, policies), "mismatch")

    def test_placement_checks_pod_affinity_selector(self):
        policies = metrics.parse_policy_table()
        validate = {"metadata": {"labels": {"app": "dbp", "dbp/stage": "validate"}},
                    "spec": {"nodeName": "worker-a"}}
        postgres = {"metadata": {"labels": {"app": "dbp", "dbp/component": "postgres"}},
                    "spec": {"nodeName": "worker-a"}}
        node = {"metadata": {"name": "worker-a", "labels": {"kubernetes.io/hostname": "worker-a"}}}
        self.assertEqual(metrics.placement_matches(validate, [validate, postgres], [node], policies), "match")
        self.assertEqual(metrics.placement_matches(validate, [validate], [node], policies), "mismatch")

    def test_no_schedule_taint_requires_a_matching_toleration(self):
        taint = {"key": "dedicated", "value": "compute", "effect": "NoSchedule"}
        allowed = [{"key": "dedicated", "operator": "Equal", "value": "compute",
                    "effect": "NoSchedule"}]
        self.assertTrue(metrics.tolerates_taint(allowed, taint))
        self.assertFalse(metrics.tolerates_taint([], taint))


if __name__ == "__main__":
    unittest.main()
