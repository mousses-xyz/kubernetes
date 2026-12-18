#!/usr/bin/env python3
"""Exercise the openmediavault-side worker finalization script with synthetic Kubernetes state."""

import copy
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch


SPEC = importlib.util.spec_from_file_location("finalize_worker", Path(__file__).with_name("finalize-worker.py"))
finalize = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(finalize)
VERSION = "v1.33.5+k3s1"


def make_node(*, ready=True, version=VERSION, labels=None, unschedulable=False, taints=None):
    node = {
        "metadata": {
            "name": finalize.WORKER,
            "labels": dict(labels) if labels is not None else {
                "topology.kubernetes.io/zone": "proxmox",
                "svccontroller.k3s.cattle.io/enablelb": "false",
            },
        },
        "spec": {},
        "status": {
            "conditions": [{"type": "Ready", "status": "True" if ready else "False", "reason": "KubeletReady"}],
            "nodeInfo": {"kubeletVersion": version},
        },
    }
    if unschedulable:
        node["spec"]["unschedulable"] = True
    if taints is not None:
        node["spec"]["taints"] = taints
    return node


def pod(name, namespace, owner_kind, owner_name):
    return {
        "metadata": {
            "namespace": namespace,
            "name": name,
            "ownerReferences": [{"kind": owner_kind, "name": owner_name, "controller": True}],
        }
    }


class FakeCluster:
    def __init__(self, node, pods=None):
        self.node = node
        self.server_node = {
            "metadata": {
                "name": finalize.NODE,
                "labels": {finalize.SERVICE_LB_KEY: finalize.SERVICE_LB_ALLOW_VALUE},
            }
        }
        self.pods = pods if pods is not None else [
            pod("kube-prometheus-stack-prometheus-node-exporter-abcde", "monitoring",
                "DaemonSet", "kube-prometheus-stack-prometheus-node-exporter")
        ]
        self.calls = []

    def kube(self, *arguments, **_options):
        self.calls.append(arguments)
        if arguments[:2] == ("get", "node"):
            if arguments[2] == finalize.WORKER:
                node = self.node
            elif arguments[2] == finalize.NODE:
                node = self.server_node
            else:
                raise AssertionError("unexpected synthetic node lookup: " + repr(arguments))
            return SimpleNamespace(stdout="" if node is None else json.dumps(node))
        if arguments[:1] == ("cordon",):
            self.node["spec"]["unschedulable"] = True
            self.node.setdefault("spec", {}).setdefault("taints", [])
            if not any(t.get("key") == finalize.CORDON_TAINT[0] for t in self.node["spec"]["taints"]):
                self.node["spec"]["taints"].append(
                    {"effect": finalize.CORDON_TAINT[1], "key": finalize.CORDON_TAINT[0], "timeAdded": "now"})
            return SimpleNamespace(stdout="node/" + finalize.WORKER + " cordoned\n")
        if arguments[:1] == ("label",):
            assignment = next(argument for argument in arguments if "=" in argument)
            key, value = assignment.split("=", 1)
            node = self.node if arguments[2] == finalize.WORKER else self.server_node
            if node is None:
                raise AssertionError("synthetic label target is missing: " + repr(arguments))
            node["metadata"]["labels"][key] = value
            return SimpleNamespace(stdout="node/" + arguments[2] + " labeled\n")
        if arguments[:2] == ("get", "pods"):
            return SimpleNamespace(stdout=json.dumps({"items": self.pods}))
        raise AssertionError("unexpected synthetic kubectl call: " + repr(arguments))

    def writes(self):
        return [arguments for arguments in self.calls if arguments[:1] in (("cordon",), ("label",))]


class FinalizeWorkerTests(unittest.TestCase):
    def use_cluster(self, cluster):
        kube_patch = patch.object(finalize, "kube", new=cluster.kube)
        kube_patch.start()
        self.addCleanup(kube_patch.stop)
        version_patch = patch.object(finalize, "server_version", return_value=VERSION)
        version_patch.start()
        self.addCleanup(version_patch.stop)

    def test_cordons_before_labeling_and_verifies(self):
        cluster = FakeCluster(make_node())
        self.use_cluster(cluster)
        version, node, pods = finalize.finish_worker(timeout=1)
        self.assertEqual(version, VERSION)
        self.assertTrue(node["spec"]["unschedulable"])
        self.assertEqual(node["metadata"]["labels"][finalize.WORKER_ROLE_KEY], "true")
        self.assertEqual(pods, ["monitoring/kube-prometheus-stack-prometheus-node-exporter-abcde"])
        write_calls = cluster.writes()
        self.assertEqual([call[0] for call in write_calls], ["cordon", "label"])

    def test_already_finished_node_is_idempotent(self):
        labels = {
            "topology.kubernetes.io/zone": "proxmox",
            "svccontroller.k3s.cattle.io/enablelb": "false",
            "node-role.kubernetes.io/worker": "true",
        }
        node = make_node(labels=labels, unschedulable=True, taints=[
            {"effect": "NoSchedule", "key": "node.kubernetes.io/unschedulable", "timeAdded": "then"}])
        cluster = FakeCluster(node)
        self.use_cluster(cluster)
        version, result, pods = finalize.finish_worker(timeout=1)
        self.assertEqual(version, VERSION)
        self.assertEqual(result["metadata"]["labels"][finalize.WORKER_ROLE_KEY], "true")
        self.assertEqual(pods, ["monitoring/kube-prometheus-stack-prometheus-node-exporter-abcde"])
        self.assertEqual(cluster.writes(), [])

    def test_labels_server_for_service_lb_allow_list(self):
        cluster = FakeCluster(make_node())
        cluster.server_node = {"metadata": {"name": finalize.NODE, "labels": {}}}
        self.use_cluster(cluster)
        version, node, pods = finalize.finish_worker(timeout=1)
        self.assertEqual(version, VERSION)
        self.assertEqual(cluster.server_node["metadata"]["labels"][finalize.SERVICE_LB_KEY], "true")
        self.assertEqual(cluster.node["metadata"]["labels"][finalize.WORKER_ROLE_KEY], "true")
        write_calls = cluster.writes()
        self.assertEqual(write_calls[0][0], "label")
        self.assertEqual(write_calls[0][2], finalize.NODE)
        self.assertIn(finalize.SERVICE_LB_KEY + "=" + finalize.SERVICE_LB_ALLOW_VALUE, write_calls[0])

    def test_missing_server_node_stops_before_changes(self):
        cluster = FakeCluster(make_node())
        cluster.server_node = None
        self.use_cluster(cluster)
        with self.assertRaises(finalize.ProvisionError) as caught:
            finalize.finish_worker(timeout=1)
        self.assertIn(finalize.NODE + " node not found", str(caught.exception))
        self.assertEqual(cluster.writes(), [])
        self.assertNotIn(finalize.WORKER_ROLE_KEY, cluster.node["metadata"]["labels"])

    def test_version_mismatch_stops_before_changes(self):
        cluster = FakeCluster(make_node(version="v1.33.4+k3s1"))
        self.use_cluster(cluster)
        with self.assertRaises(finalize.ProvisionError) as caught:
            finalize.finish_worker(timeout=1)
        self.assertIn("does not match", str(caught.exception))
        self.assertEqual(cluster.writes(), [])
        self.assertNotIn(finalize.WORKER_ROLE_KEY, cluster.node["metadata"]["labels"])

    def test_missing_agent_label_stops_before_changes(self):
        cluster = FakeCluster(make_node(labels={"topology.kubernetes.io/zone": "proxmox"}))
        self.use_cluster(cluster)
        with self.assertRaises(finalize.ProvisionError) as caught:
            finalize.finish_worker(timeout=1)
        self.assertIn("svccontroller.k3s.cattle.io/enablelb", str(caught.exception))
        self.assertEqual(cluster.writes(), [])

    def test_unexpected_taint_stops_before_changes(self):
        cluster = FakeCluster(make_node(taints=[
            {"effect": "NoSchedule", "key": "ai.mousses.xyz/inference", "value": "true"}]))
        self.use_cluster(cluster)
        with self.assertRaises(finalize.ProvisionError) as caught:
            finalize.finish_worker(timeout=1)
        self.assertIn("unexpected taint", str(caught.exception))
        self.assertEqual(cluster.writes(), [])

    def test_service_lb_pod_is_rejected(self):
        pods = [pod("svclb-traefik-abcde", "kube-system", "DaemonSet", "svclb-traefik-abcde")]
        cluster = FakeCluster(make_node(), pods=pods)
        self.use_cluster(cluster)
        with self.assertRaises(finalize.ProvisionError) as caught:
            finalize.finish_worker(timeout=1)
        self.assertIn("ServiceLB pod", str(caught.exception))
        self.assertTrue(cluster.node["spec"]["unschedulable"])
        self.assertEqual(cluster.node["metadata"]["labels"][finalize.WORKER_ROLE_KEY], "true")

    def test_non_daemonset_pod_is_rejected(self):
        pods = [pod("my-app-12345", "default", "ReplicaSet", "my-app-abcdef")]
        cluster = FakeCluster(make_node(), pods=pods)
        self.use_cluster(cluster)
        with self.assertRaises(finalize.ProvisionError) as caught:
            finalize.finish_worker(timeout=1)
        self.assertIn("application workload", str(caught.exception))

    def test_waits_for_node_and_ready_condition(self):
        nodes = [None, make_node(ready=False), make_node(ready=True)]
        with patch.object(finalize, "get_node", side_effect=nodes), \
                patch.object(finalize.time, "monotonic", return_value=0.0), \
                patch.object(finalize.time, "sleep") as sleep:
            result = finalize.wait_for_node(finalize.WORKER, timeout=10)
        self.assertTrue(finalize.node_ready(result))
        self.assertEqual(sleep.call_count, 2)

    def test_wait_timeout(self):
        with patch.object(finalize, "get_node", return_value=None), \
                patch.object(finalize.time, "monotonic", side_effect=[0.0, 5.0]), \
                patch.object(finalize.time, "sleep"):
            with self.assertRaises(finalize.ProvisionError) as caught:
                finalize.wait_for_node(finalize.WORKER, timeout=5)
        self.assertIn("did not become Ready", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
