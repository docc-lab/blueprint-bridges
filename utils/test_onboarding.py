import importlib.util
from contextlib import redirect_stdout
import io
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml
import deployment_checks as checks
from smoke_deployment import fresh_trace

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("converter", ROOT / "d2k8s/d2k8s.py")
converter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(converter)


def node(name="worker", cpu="4", **spec):
    return {"metadata": {"name": name, "labels": {"kubernetes.io/hostname": name}},
            "spec": spec, "status": {"allocatable": {"cpu": cpu, "memory": "8Gi"},
                                     "conditions": [{"type": "Ready", "status": "True"}]}}


def workload(name="app", cpu="1", pinned="worker", kind="Deployment"):
    pod = {"containers": [{"name": name, "image": "app:test", "ports": [{"containerPort": 2000}],
                           "resources": {"requests": {"cpu": cpu}}}]}
    if pinned:
        pod["nodeSelector"] = {"kubernetes.io/hostname": pinned}
    return {"kind": kind, "metadata": {"name": name}, "spec": {"template": {"spec": pod}}}


class OnboardingTest(unittest.TestCase):
    def test_incomplete_seeding_fails(self):
        spec = importlib.util.spec_from_file_location("social_seed", ROOT / "examples/dsb_sn/scripts/init_social_graph.py")
        seed = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(seed)
        with redirect_stdout(io.StringIO()):
            seed.printResults(["Success", "Success"])
            with self.assertRaisesRegex(RuntimeError, "1 social graph operations failed"):
                seed.printResults(["Success", "500 database unavailable"])

    def test_smoke_requires_a_fresh_multiservice_trace(self):
        trace = {"traceID": "test", "processes": {"p1": {"serviceName": "frontend"},
                  "p2": {"serviceName": "backend"}},
                 "spans": [{"operationName": "Frontend.ComposePost", "startTime": 100}]}
        self.assertIsNone(fresh_trace([trace], "ComposePost", 101))
        self.assertIsNone(fresh_trace([trace], "SearchHandler", 99))
        self.assertEqual(fresh_trace([trace], "ComposePost", 99)["trace_id"], "test")
        trace["processes"].pop("p2")
        self.assertIsNone(fresh_trace([trace], "ComposePost", 99))

    def test_every_docker_failure_stops_the_build(self):
        for service, stages in (({"build": "."}, ["build", "push"]),
                                ({"image": "mongo:4.4"}, ["pull", "tag", "push"])):
            for failed in stages:
                calls = []
                def run(command, **kwargs):
                    calls.append(command[1])
                    if command[1] == failed:
                        raise subprocess.CalledProcessError(42, command)
                with self.subTest(service=service, failed=failed), patch.object(converter.subprocess, "run", run):
                    with self.assertRaises(subprocess.CalledProcessError):
                        converter.build_and_push_images({"first": service, "later": service}, "registry:5000", ".")
                self.assertEqual(calls, stages[:stages.index(failed)+1])

    def test_cli_failure_is_nonzero(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / "compose.yml").write_text("services:\n  audit:\n    build: .\n")
            (path / "docker").write_text("#!/bin/sh\nexit 42\n")
            (path / "docker").chmod(0o755)
            import os
            result = subprocess.run([sys.executable, ROOT / "d2k8s/d2k8s.py", path / "compose.yml",
                                     path / "out", "--registry", "invalid:5000", "--build-only"],
                                    env=dict(os.environ, PATH=tmp + ":" + os.environ["PATH"]),
                                    capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn("have been written", result.stdout)

    def test_untagged_upstream_image_matches_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cache.yaml"
            doc = workload(name="cache", pinned=None)
            path.write_text(yaml.safe_dump(doc))
            converter.update_image_references(tmp, "registry:5000", {"cache": {"image": "memcached"}})
            image = yaml.safe_load(path.read_text())["spec"]["template"]["spec"]["containers"][0]["image"]
            self.assertEqual(image, "registry:5000/memcached:latest")
            with patch.object(converter.subprocess, "run") as run:
                converter.build_and_push_images({"cache": {"image": "memcached"}}, "registry:5000", tmp)
            self.assertEqual(run.call_args.args[0], ["docker", "push", image])

    def test_missing_unready_or_tainted_node_is_rejected(self):
        bad_ready = node()
        bad_ready["status"]["conditions"][0]["status"] = "False"
        for nodes in ([node("elsewhere")], [node(unschedulable=True)], [bad_ready],
                      [node(taints=[{"key": "reserved", "effect": "NoSchedule"}])]):
            with self.subTest(nodes=nodes), self.assertRaisesRegex(ValueError, "no Ready schedulable"):
                checks.check_capacity([workload()], nodes)

    def test_aggregate_cpu_includes_collector_daemonset(self):
        docs = [workload("one", "2"), workload("two", "2"), workload("collector", "1", None, "DaemonSet")]
        with self.assertRaisesRegex(ValueError, "planned cpu requests 5 exceed"):
            checks.check_capacity(docs, [node()])
        docs[1]["spec"]["template"]["spec"]["containers"][0].pop("resources")
        checks.check_capacity(docs, [node()])

    def test_limits_default_to_requests_and_memory_is_checked(self):
        doc = workload()
        doc["spec"]["template"]["spec"]["containers"][0]["resources"] = {"limits": {"memory": "9Gi"}}
        with self.assertRaisesRegex(ValueError, "requests exceed"):
            checks.check_capacity([doc], [node()])

    def test_failed_rollout_aborts_with_diagnostics(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name in ("first", "second"):
                (Path(tmp) / (name + ".yaml")).write_text(yaml.safe_dump(workload(name)))
            def run(command, **kwargs):
                if "rollout" in command:
                    raise subprocess.CalledProcessError(1, command)
            with patch.object(checks.subprocess, "run", side_effect=run) as runner:
                with self.assertRaises(subprocess.CalledProcessError):
                    checks.wait(tmp, timeout=1)
            rollouts = [call.args[0] for call in runner.call_args_list if "rollout" in call.args[0]]
            self.assertEqual(len(rollouts), 1)
            self.assertTrue(any("describe" in call.args[0] for call in runner.call_args_list))

    def test_probes_check_the_application_port(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "app.yaml"
            path.write_text(yaml.safe_dump(workload()))
            checks.prepare(tmp)
            container = yaml.safe_load(path.read_text())["spec"]["template"]["spec"]["containers"][0]
            self.assertEqual(container["readinessProbe"]["tcpSocket"]["port"], 2000)
            self.assertIn("startupProbe", container)


if __name__ == "__main__":
    unittest.main()
