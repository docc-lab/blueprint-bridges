#!/usr/bin/env python3
"""Exercise a deployed benchmark and require a fresh distributed trace in Jaeger."""
import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import urlopen

import yaml


@contextmanager
def forward(service, port, namespace):
    command = ["kubectl"] + (["-n", namespace] if namespace else [])
    with tempfile.TemporaryFile(mode="w+") as log:
        process = subprocess.Popen(command + ["port-forward", "--address=127.0.0.1",
                                             "service/" + service, ":" + str(port)],
                                   stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                log.seek(0)
                text = log.read()
                match = re.search(r"Forwarding from 127\.0\.0\.1:(\d+)", text)
                if match:
                    yield "http://127.0.0.1:" + match[1]
                    return
                if process.poll() is not None:
                    raise RuntimeError(f"port-forward failed: {text}")
                time.sleep(0.2)
            raise TimeoutError(f"port-forward for {service} timed out")
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def request(base, path, params=None):
    url = base + path + ("?" + urlencode(params) if params else "")
    with urlopen(url, timeout=30) as response:
        return json.load(response)


def fresh_trace(traces, operation, since):
    for trace in traces:
        spans = trace.get("spans", [])
        services = {p["serviceName"] for p in trace.get("processes", {}).values()}
        if len(services) >= 2 and any(operation in s["operationName"] and s["startTime"] >= since for s in spans):
            return {"trace_id": trace["traceID"], "span_count": len(spans), "services": sorted(services)}
    return None


def smoke(build, app, timeout, namespace=None):
    services = []
    for path in (build / "k8s").glob("*.yaml"):
        doc = yaml.safe_load(path.read_text())
        if doc and doc.get("kind") == "Service":
            services.append(doc["metadata"]["name"])
            namespace = namespace or doc["metadata"].get("namespace")
    prefix = "wrk2api-service-" if app == "social-network" else "frontend-service-"
    frontend = next((s for s in services if s.startswith(prefix)), None)
    jaeger = next((s for s in services if s.startswith("jaeger-")), None)
    if not frontend or not jaeger:
        raise ValueError(f"{build}/k8s must contain the {app} frontend and Jaeger Services")
    with forward(frontend, 2000, namespace) as api, forward(jaeger, 16686, namespace) as traces_api:
        if app == "social-network":
            user_id = time.time_ns() % 1_000_000_000_000
            username = "blueprint_smoke_" + str(user_id)
            request(api, "/Register", {"firstName": "Blueprint", "lastName": "Smoke", "username": username,
                                       "password": "smoke-only", "userId": user_id})
            since = time.time_ns() // 1000
            response = request(api, "/ComposePost", {"userId": user_id, "username": username, "post_type": 0,
                                                      "text": "Blueprint onboarding smoke", "media_types": "[]", "media_ids": "[]"})
            if not isinstance(response.get("Ret0"), int) or response["Ret0"] < 0:
                raise RuntimeError(f"ComposePost returned an invalid post ID: {response}")
            operation = "ComposePost"
        else:
            login = request(api, "/UserHandler", {"username": "Cornell_1", "password": "1111111111"})
            if login.get("Ret0") != "Login successful":
                raise RuntimeError(f"login failed: {login}")
            since = time.time_ns() // 1000
            response = request(api, "/SearchHandler", {"customerName": "Smoke", "inDate": "2015-04-09",
                "outDate": "2015-04-10", "lat": 37.7835, "lon": -122.41, "locale": "en"})
            if not response.get("Ret0"):
                raise RuntimeError(f"search returned no hotel profiles: {response}")
            operation = "SearchHandler"
        print(f"HTTP {operation} succeeded; waiting for a fresh distributed trace", flush=True)
        deadline = time.monotonic() + timeout
        last_error = "no matching trace"
        while time.monotonic() < deadline:
            try:
                names = request(traces_api, "/api/services")["data"]
                for name in names:
                    if not any(part in name.lower() for part in ("wrk2api", "frontend")):
                        continue
                    data = request(traces_api, "/api/traces", {"service": name, "start": since,
                        "end": time.time_ns() // 1000, "limit": 20})["data"]
                    result = fresh_trace(data, operation, since)
                    if result:
                        result.update(app=app, operation=operation, request_started_us=since,
                                      frontend=frontend, jaeger=jaeger)
                        (build / "smoke-result.json").write_text(json.dumps(result, indent=2) + "\n")
                        print(json.dumps(result, indent=2), flush=True)
                        return result
            except (URLError, KeyError, ValueError) as error:
                last_error = str(error)
            time.sleep(2)
        raise TimeoutError(f"no fresh distributed {operation} trace within {timeout}s: {last_error}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app", choices=("social-network", "hotel"), required=True)
    parser.add_argument("--build-dir", type=Path, required=True)
    parser.add_argument("--namespace")
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    if args.timeout < 1:
        parser.error("--timeout must be positive")
    try:
        smoke(args.build_dir.resolve(), args.app, args.timeout, args.namespace)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        sys.exit(f"ERROR: {error}")
