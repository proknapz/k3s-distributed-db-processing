#!/usr/bin/env python3
"""Compare the placement table with rendered scenario-3 Kubernetes policies."""
import json
import re
import subprocess
import sys
from pathlib import Path

try:
    import yaml
except ImportError as exc:
    raise SystemExit("Install checker dependencies with: python -m pip install -r scripts/requirements-check-policies.txt") from exc


ROOT = Path(__file__).resolve().parents[1]
TABLE = ROOT / "docs" / "PLACEMENT-POLICIES.md"
OVERLAY = ROOT / "k8s" / "overlays" / "scenario-3-policies"
SERVICES = {
    "api": ("Deployment", "api"),
    "postgres": ("StatefulSet", "postgres"),
    "redis": ("Deployment", "redis"),
    "validate": ("Deployment", "validate"),
    "clean": ("Deployment", "clean"),
    "dedupe": ("Deployment", "dedupe"),
    "stats": ("Deployment", "stats"),
    "anomaly": ("Deployment", "anomaly"),
    "sort": ("Deployment", "sort"),
    "report": ("Deployment", "report"),
    "join": ("Deployment", "join"),
}
POLICY_COLUMNS = ("node affinity", "pod affinity", "pod anti-affinity", "toleration", "topology spread")


def read_table():
    lines = TABLE.read_text(encoding="utf-8").splitlines()
    header = None
    rows = {}
    for line in lines:
        if not line.strip().startswith("|"):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if cells and cells[0].lower() == "service":
            header = [cell.lower() for cell in cells]
            continue
        if not header or not cells or set(cells[0]) <= {"-", ":"}:
            continue
        if len(cells) != len(header):
            raise ValueError(f"table row has {len(cells)} cells; expected {len(header)}: {line}")
        row = dict(zip(header, cells))
        name = row["service"]
        if name in rows:
            raise ValueError(f"duplicate policy table service: {name}")
        rows[name] = row
    if not header:
        raise ValueError("policy table header not found")
    expected = {"service", "replicas", "requests / limits", *POLICY_COLUMNS, "rationale"}
    missing_columns = expected - set(header)
    if missing_columns:
        raise ValueError(f"policy table is missing columns: {', '.join(sorted(missing_columns))}")
    if set(rows) != set(SERVICES):
        raise ValueError(f"policy rows mismatch; missing={sorted(set(SERVICES)-set(rows))}, "
                         f"extra={sorted(set(rows)-set(SERVICES))}")
    for name, row in rows.items():
        for column, value in row.items():
            if not value.strip():
                raise ValueError(f"blank policy cell: {name} / {column}")
        if row["rationale"].strip() == "—":
            raise ValueError(f"missing rationale for {name}")
    return rows


def parse_expected(cell, service, column):
    if cell.lower().startswith("none, because "):
        return []
    raw = cell.strip().strip("`").strip()
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"{service} / {column} must be JSON or 'none, because ...': {exc}") from exc
    if not isinstance(value, list):
        raise ValueError(f"{service} / {column} must contain a JSON array")
    return value


def node_affinity(spec):
    affinity = spec.get("affinity", {}).get("nodeAffinity", {})
    actual = []
    for preferred in affinity.get("preferredDuringSchedulingIgnoredDuringExecution", []):
        selector = preferred["preference"]
        if selector.get("matchFields"):
            raise ValueError("node affinity matchFields are not represented in the policy table")
        for expression in selector.get("matchExpressions", []):
            actual.append({"kind": "preferred", "weight": preferred["weight"], **expression})
    required = affinity.get("requiredDuringSchedulingIgnoredDuringExecution", {})
    for term in required.get("nodeSelectorTerms", []):
        if term.get("matchFields"):
            raise ValueError("node affinity matchFields are not represented in the policy table")
        for expression in term.get("matchExpressions", []):
            actual.append({"kind": "required", **expression})
    for item in actual:
        item["values"] = sorted(item.get("values", []))
    return sorted(actual, key=canonical)


def pod_affinity(spec, field):
    rules = spec.get("affinity", {}).get(field, {})
    actual = []
    for preferred in rules.get("preferredDuringSchedulingIgnoredDuringExecution", []):
        term = preferred["podAffinityTerm"]
        actual.append({"kind": "preferred", "weight": preferred["weight"],
                       "topologyKey": term.get("topologyKey"),
                       "selector": term.get("labelSelector", {}).get("matchLabels", {})})
        if term.get("labelSelector", {}).get("matchExpressions"):
            raise ValueError("pod affinity matchExpressions are not represented in the policy table")
    for term in rules.get("requiredDuringSchedulingIgnoredDuringExecution", []):
        actual.append({"kind": "required", "topologyKey": term.get("topologyKey"),
                       "selector": term.get("labelSelector", {}).get("matchLabels", {})})
        if term.get("labelSelector", {}).get("matchExpressions"):
            raise ValueError("pod affinity matchExpressions are not represented in the policy table")
    return sorted(actual, key=canonical)


def tolerations(spec):
    fields = ("key", "operator", "value", "effect", "tolerationSeconds")
    return sorted(({key: item[key] for key in fields if key in item}
                   for item in spec.get("tolerations", [])), key=canonical)


def topology_spread(spec):
    actual = []
    optional = ("minDomains", "nodeAffinityPolicy", "nodeTaintsPolicy")
    for constraint in spec.get("topologySpreadConstraints", []):
        selector = constraint.get("labelSelector", {})
        if selector.get("matchExpressions"):
            raise ValueError("topology spread matchExpressions are not represented in the policy table")
        item = {"maxSkew": constraint["maxSkew"], "topologyKey": constraint["topologyKey"],
                "whenUnsatisfiable": constraint["whenUnsatisfiable"],
                "selector": selector.get("matchLabels", {})}
        item.update({key: constraint[key] for key in optional if key in constraint})
        actual.append(item)
    return sorted(actual, key=canonical)


def canonical(item):
    return json.dumps(item, sort_keys=True, separators=(",", ":"))


def resources(cell, service):
    match = re.fullmatch(r"(.+?)\s*/\s*(.+)", cell)
    if not match:
        raise ValueError(f"{service}: requests / limits must be 'key=value,... / key=value,...'")

    def parse_side(text):
        result = {}
        for entry in text.split(","):
            key, separator, value = entry.strip().partition("=")
            if not separator or not key or not value:
                raise ValueError(f"{service}: malformed resource setting: {entry}")
            result[key] = value
        return result

    return parse_side(match.group(1)), parse_side(match.group(2))


def main():
    rows = read_table()
    built = subprocess.run(["kubectl", "kustomize", str(OVERLAY)], cwd=ROOT,
                           capture_output=True, text=True, check=False)
    if built.returncode:
        raise RuntimeError(f"kubectl kustomize failed: {built.stderr.strip()}")
    docs = [doc for doc in yaml.safe_load_all(built.stdout) if doc]
    objects = {(doc.get("kind"), doc.get("metadata", {}).get("name")): doc for doc in docs}

    errors = []
    for service, (kind, name) in SERVICES.items():
        row = rows[service]
        workload = objects.get((kind, name))
        if workload is None:
            errors.append(f"{service}: missing {kind}/{name} in rendered overlay")
            continue
        pod = workload["spec"]["template"]
        spec = pod["spec"]
        labels = pod["metadata"].get("labels", {})
        label_key = "dbp/component" if service in {"api", "postgres", "redis"} else "dbp/stage"
        if labels.get("app") != "dbp" or labels.get(label_key) != service:
            errors.append(f"{service}: pod labels must include app=dbp and {label_key}={service}")
        if workload["spec"].get("replicas") != int(row["replicas"]):
            errors.append(f"{service}: replicas table={row['replicas']}, manifest={workload['spec'].get('replicas')}")

        container_name = service if service in {"api", "postgres", "redis"} else "worker"
        container = next((item for item in spec.get("containers", []) if item.get("name") == container_name), None)
        if not container:
            errors.append(f"{service}: container {container_name} not found")
        else:
            try:
                expected_requests, expected_limits = resources(row["requests / limits"], service)
                actual_resources = container.get("resources", {})
                actual_requests = {key: str(value) for key, value in actual_resources.get("requests", {}).items()}
                actual_limits = {key: str(value) for key, value in actual_resources.get("limits", {}).items()}
                if actual_requests != expected_requests or actual_limits != expected_limits:
                    errors.append(f"{service}: resource table={expected_requests}/{expected_limits}, "
                                  f"manifest={actual_requests}/{actual_limits}")
            except ValueError as exc:
                errors.append(str(exc))

        getters = {
            "node affinity": lambda: node_affinity(spec),
            "pod affinity": lambda: pod_affinity(spec, "podAffinity"),
            "pod anti-affinity": lambda: pod_affinity(spec, "podAntiAffinity"),
            "toleration": lambda: tolerations(spec),
            "topology spread": lambda: topology_spread(spec),
        }
        for column, getter in getters.items():
            try:
                expected = parse_expected(row[column], service, column)
                expected = sorted(expected, key=canonical)
                actual = getter()
                if canonical(expected) != canonical(actual):
                    errors.append(f"{service} / {column}: table={canonical(expected)} manifest={canonical(actual)}")
            except (KeyError, TypeError, ValueError) as exc:
                errors.append(f"{service} / {column}: {exc}")

    expected_objects = {(kind, name) for kind, name in SERVICES.values()}
    missing = expected_objects - set(objects)
    if missing:
        errors.append(f"rendered overlay missing workloads: {sorted(missing)}")
    if errors:
        print("Policy check failed:", file=sys.stderr)
        for error in errors:
            print(f"- {error}", file=sys.stderr)
        return 1
    print(f"Policy table matches {len(SERVICES)} services in scenario-3-policies.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, ValueError) as exc:
        raise SystemExit(str(exc)) from exc
