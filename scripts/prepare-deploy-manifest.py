#!/usr/bin/env python3
"""Keep legacy PostgreSQL identity and PVC fields while applying a scenario."""
import argparse
import json
from pathlib import Path

import yaml


POD_POLICY_FIELDS = ("affinity", "nodeSelector", "tolerations", "topologySpreadConstraints")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--postgres-patch", required=True, type=Path)
    parser.add_argument("--preserve-postgres", action="store_true")
    parser.add_argument("--database-host", required=True)
    parser.add_argument("--database-name", required=True)
    args = parser.parse_args()

    documents = [doc for doc in yaml.safe_load_all(args.input.read_text(encoding="utf-8")) if doc]
    postgres = next((doc for doc in documents
                     if doc.get("kind") == "StatefulSet"
                     and doc.get("metadata", {}).get("name") == "postgres"), None)
    if postgres is None:
        raise SystemExit("Rendered scenario has no StatefulSet/postgres")
    app_config = next((doc for doc in documents
                       if doc.get("kind") == "ConfigMap"
                       and doc.get("metadata", {}).get("name") == "app-config"), None)
    if app_config is None:
        raise SystemExit("Rendered scenario has no ConfigMap/app-config")
    app_config.setdefault("data", {})["PGHOST"] = args.database_host
    app_config["data"]["PGDATABASE"] = args.database_name

    # Client-side apply does not reliably clear scheduling fields left behind by an
    # earlier overlay when those fields were absent from its saved last-applied object.
    # Emit explicit nulls so moving from a constrained scenario to the baseline removes
    # old node affinity, tolerations, and spread constraints.
    for doc in documents:
        if doc.get("kind") != "Deployment":
            continue
        pod_spec = doc.get("spec", {}).get("template", {}).get("spec", {})
        for field in POD_POLICY_FIELDS:
            pod_spec.setdefault(field, None)

    kept = [doc for doc in documents if not args.preserve_postgres or (
        (doc.get("kind"), doc.get("metadata", {}).get("name")) not in {
            ("StatefulSet", "postgres"), ("Service", "postgres")
        }
    )]
    args.output.write_text(yaml.safe_dump_all(kept, sort_keys=False), encoding="utf-8")

    if not args.preserve_postgres:
        args.postgres_patch.write_text("{}", encoding="utf-8")
        return

    template_spec = postgres["spec"]["template"]["spec"]
    patch_spec = {field: template_spec.get(field) for field in POD_POLICY_FIELDS}
    desired_container = next((container for container in template_spec.get("containers", [])
                              if container.get("name") == "postgres"), None)
    if desired_container is None:
        raise SystemExit("Rendered PostgreSQL container not found")
    patch_spec["containers"] = [{
        "name": "postgres",
        "resources": desired_container.get("resources"),
    }]
    patch = {"spec": {"template": {
        "metadata": {"labels": {"dbp/role": "database"}},
        "spec": patch_spec,
    }}}
    args.postgres_patch.write_text(json.dumps(patch), encoding="utf-8")


if __name__ == "__main__":
    main()
