#!/usr/bin/env python3
"""Prepare probes, check cluster capacity, and wait for generated workloads."""
import argparse
from collections import defaultdict
from decimal import Decimal
import json
from pathlib import Path
import subprocess
import sys
import time

import yaml

KINDS = {"Deployment", "DaemonSet", "StatefulSet"}


def workloads(directory):
    result = []
    for path in sorted(Path(directory).glob("*.yaml")):
        doc = yaml.safe_load(path.read_text())
        if doc and doc.get("kind") in KINDS:
            result.append((path, doc))
    if not result:
        raise ValueError(f"no workloads in {directory}")
    return result


def prepare(directory):
    for path, doc in workloads(directory):
        for container in doc["spec"]["template"]["spec"]["containers"]:
            ports = container.get("ports", [])
            if not ports:
                raise ValueError(f"{doc['metadata']['name']}: cannot infer a readiness port")
            port = ports[0]["containerPort"]
            container.setdefault("startupProbe", {
                "tcpSocket": {"port": port}, "periodSeconds": 2, "failureThreshold": 150})
            container.setdefault("readinessProbe", {
                "tcpSocket": {"port": port}, "periodSeconds": 5})
        path.write_text(yaml.safe_dump(doc, sort_keys=False))


def quantity(value):
    value = str(value)
    for suffix, factor in (("Ki", 1024), ("Mi", 1024**2), ("Gi", 1024**3),
                           ("Ti", 1024**4), ("n", 1e-9), ("u", 1e-6), ("m", 1e-3),
                           ("k", 1000), ("M", 1000**2), ("G", 1000**3), ("T", 1000**4)):
        if value.endswith(suffix):
            return Decimal(value[:-len(suffix)]) * Decimal(str(factor))
    return Decimal(value)


def requests(pod):
    # Kubernetes defaults a missing request to its limit.
    def resource(container, key):
        resources = container.get("resources", {})
        return quantity(resources.get("requests", {}).get(key,
                        resources.get("limits", {}).get(key, 0)))
    return {key: max(sum(resource(c, key) for c in pod.get("containers", [])),
                     max((resource(c, key) for c in pod.get("initContainers", [])), default=0))
                 + quantity(pod.get("overhead", {}).get(key, 0))
            for key in ("cpu", "memory")}


def eligible(node, pod):
    if node.get("spec", {}).get("unschedulable"):
        return False
    if not any(c["type"] == "Ready" and c["status"] == "True"
               for c in node.get("status", {}).get("conditions", [])):
        return False
    labels = node["metadata"].get("labels", {})
    if any(labels.get(k) != v for k, v in pod.get("nodeSelector", {}).items()):
        return False
    for taint in node.get("spec", {}).get("taints", []):
        if taint["effect"] not in ("NoSchedule", "NoExecute"):
            continue
        if not any((not t.get("effect") or t["effect"] == taint["effect"])
                   and (t.get("key") == taint["key"] or (not t.get("key") and t.get("operator") == "Exists"))
                   and (t.get("operator") == "Exists" or t.get("value", "") == taint.get("value", ""))
                   for t in pod.get("tolerations", [])):
            return False
    return True


def check_capacity(documents, nodes):
    """Check node selectors and planned requests against allocatable capacity.

    This is a preflight, not a replacement for the scheduler: existing workloads,
    affinity, quotas, and changes during a build can still prevent a rollout.
    """
    reserved = defaultdict(lambda: {"cpu": Decimal(0), "memory": Decimal(0)})
    for doc in documents:
        pod = doc["spec"]["template"]["spec"]
        name = doc["metadata"]["name"]
        candidates = [n for n in nodes if eligible(n, pod)]
        if not candidates:
            raise ValueError(f"{name}: no Ready schedulable node matches {pod.get('nodeSelector', {})}; "
                             "check node names, taints, and placement")
        demand = requests(pod)
        if not any(all(demand[k] <= quantity(n["status"]["allocatable"].get(k, 0)) for k in demand)
                   for n in candidates):
            raise ValueError(f"{name}: requests exceed every eligible node's allocatable CPU or memory")
        if doc["kind"] == "DaemonSet" or len(candidates) == 1:
            count = 1 if doc["kind"] == "DaemonSet" else doc["spec"].get("replicas", 1)
            for node in candidates:
                totals = reserved[node["metadata"]["name"]]
                for key in demand:
                    totals[key] += count * demand[key]
    for node in nodes:
        name = node["metadata"]["name"]
        for key, demand in reserved[name].items():
            capacity = quantity(node["status"]["allocatable"].get(key, 0))
            if demand > capacity:
                raise ValueError(f"{name}: planned {key} requests {demand} exceed allocatable {capacity}; "
                                 "reduce requests or change placement (--no-pin-requests only removes pinning resources)")


def preflight(directory):
    result = subprocess.run(["kubectl", "get", "nodes", "-o", "json"],
                            capture_output=True, text=True, check=True, timeout=30)
    check_capacity([doc for _, doc in workloads(directory)], json.loads(result.stdout)["items"])
    print("Cluster preflight passed: placement, node readiness, CPU and memory capacity", flush=True)


def wait(directory, timeout=600, namespace=None):
    command = ["kubectl"] + (["-n", namespace] if namespace else [])
    deadline = time.monotonic() + timeout
    for _, doc in workloads(directory):
        resource = doc["kind"].lower() + "/" + doc["metadata"]["name"]
        try:
            remaining = max(1, int(deadline - time.monotonic()))
            if time.monotonic() >= deadline:
                raise TimeoutError(f"deployment readiness timed out after {timeout}s")
            subprocess.run(command + ["rollout", "status", resource, f"--timeout={remaining}s"],
                           check=True, timeout=remaining + 10)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, TimeoutError):
            for args in (["get", "pods", "-o", "wide"], ["describe", resource],
                         ["get", "events", "--sort-by=.lastTimestamp"]):
                try:
                    subprocess.run(command + args, timeout=30, check=False)
                except (OSError, subprocess.TimeoutExpired):
                    pass
            raise
    print("All workloads passed rollout readiness", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "preflight", "wait"))
    parser.add_argument("directory", type=Path)
    parser.add_argument("--timeout", type=int, default=600)
    parser.add_argument("--namespace")
    args = parser.parse_args()
    if args.timeout < 1:
        parser.error("--timeout must be positive")
    if args.action == "wait":
        wait(args.directory, args.timeout, args.namespace)
    else:
        {"prepare": prepare, "preflight": preflight}[args.action](args.directory)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        sys.exit(f"ERROR: {error}")
