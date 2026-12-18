#!/usr/bin/env python3
"""Finish k3s-worker-1 provisioning from openmediavault: label, cordon, and verify.

k3s ServiceLB switches to allow-list mode as soon as any node carries the
svccontroller.k3s.cattle.io/enablelb label, so openmediavault must be labeled
enablelb=true before a worker with enablelb=false joins. This script enforces
that server label before checking the worker.

Run on openmediavault as root after the Ansible join completes:
    sudo python3 -B scripts/k3s/finalize-worker.py
"""

import json
import os
import platform
import re
import shutil
import subprocess
import sys
import time


NODE = "openmediavault"
WORKER = "k3s-worker-1"
WORKER_ROLE_KEY = "node-role.kubernetes.io/worker"
WORKER_ROLE_VALUE = "true"
SERVICE_LB_KEY = "svccontroller.k3s.cattle.io/enablelb"
SERVICE_LB_ALLOW_VALUE = "true"
EXPECTED_AGENT_LABELS = {
    "topology.kubernetes.io/zone": "proxmox",
    SERVICE_LB_KEY: "false",
}
CORDON_TAINT = ("node.kubernetes.io/unschedulable", "NoSchedule")
DEFAULT_TIMEOUT = 300
POLL_INTERVAL = 5


class ProvisionError(Exception):
    pass


def run(arguments, *, capture=False, timeout=30):
    try:
        result = subprocess.run(arguments, text=True, capture_output=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise ProvisionError("command timed out: " + " ".join(arguments[:3]))
    if result.returncode:
        detail = result.stderr.strip() or result.stdout.strip()
        raise ProvisionError("command failed: " + " ".join(arguments[:4]) + ": " + detail)
    return result


def kube(*arguments, **options):
    return run(["k3s", "kubectl", "--request-timeout=20s", *arguments], **options)


def server_version():
    result = run(["k3s", "--version"], capture=True)
    match = re.search(r"^k3s version (\S+)", result.stdout, re.MULTILINE)
    if not match:
        raise ProvisionError("could not read the k3s server version")
    return match.group(1)


def get_node(name):
    result = kube("get", "node", name, "--ignore-not-found=true", "-o", "json", capture=True)
    if not result.stdout.strip():
        return None
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise ProvisionError("could not parse node JSON: " + str(error))


def node_ready(node):
    return any(
        condition.get("type") == "Ready" and condition.get("status") == "True"
        for condition in node.get("status", {}).get("conditions", [])
    )


def wait_for_node(name, *, timeout=DEFAULT_TIMEOUT, interval=POLL_INTERVAL):
    deadline = time.monotonic() + timeout
    while True:
        node = get_node(name)
        if node is not None and node_ready(node):
            return node
        if time.monotonic() >= deadline:
            state = "missing" if node is None else "not Ready"
            raise ProvisionError(name + " did not become Ready within " + str(timeout) + "s (" + state + ")")
        time.sleep(interval)


def unexpected_taints(node):
    taints = node.get("spec", {}).get("taints") or []
    return [
        taint for taint in taints
        if not (taint.get("key") == CORDON_TAINT[0] and taint.get("effect") == CORDON_TAINT[1])
    ]


def validate_node(node, version, *, require_cordoned, require_worker_label):
    if not node_ready(node):
        raise ProvisionError(WORKER + " is not Ready")
    actual_version = node.get("status", {}).get("nodeInfo", {}).get("kubeletVersion")
    if actual_version != version:
        raise ProvisionError(
            WORKER + " kube version " + repr(actual_version) +
            " does not match " + NODE + " k3s version " + repr(version)
        )
    labels = node.get("metadata", {}).get("labels") or {}
    for key, expected in EXPECTED_AGENT_LABELS.items():
        if labels.get(key) != expected:
            raise ProvisionError(
                WORKER + " label " + key + "=" + repr(labels.get(key)) +
                "; expected " + repr(expected)
            )
    if require_worker_label and labels.get(WORKER_ROLE_KEY) != WORKER_ROLE_VALUE:
        raise ProvisionError(WORKER + " is missing " + WORKER_ROLE_KEY + "=" + WORKER_ROLE_VALUE)
    if require_cordoned and not node.get("spec", {}).get("unschedulable"):
        raise ProvisionError(WORKER + " is not cordoned")
    extra_taints = unexpected_taints(node)
    if extra_taints:
        raise ProvisionError(
            WORKER + " has unexpected taint(s): " +
            json.dumps(extra_taints, sort_keys=True, separators=(",", ":"))
        )


def ensure_cordoned(node):
    if node.get("spec", {}).get("unschedulable"):
        print(WORKER + " is already cordoned", flush=True)
        return
    print("cordoning " + WORKER, flush=True)
    kube("cordon", WORKER, capture=True)


def ensure_server_service_lb_label():
    node = get_node(NODE)
    if node is None:
        raise ProvisionError(NODE + " node not found")
    labels = node.get("metadata", {}).get("labels") or {}
    if labels.get(SERVICE_LB_KEY) == SERVICE_LB_ALLOW_VALUE:
        print(NODE + " already has " + SERVICE_LB_KEY + "=" + SERVICE_LB_ALLOW_VALUE, flush=True)
        return
    print("labeling " + NODE + " " + SERVICE_LB_KEY + "=" + SERVICE_LB_ALLOW_VALUE, flush=True)
    kube("label", "node", NODE, SERVICE_LB_KEY + "=" + SERVICE_LB_ALLOW_VALUE, "--overwrite", capture=True)
    node = get_node(NODE)
    if node is None:
        raise ProvisionError(NODE + " disappeared after ServiceLB label")
    labels = node.get("metadata", {}).get("labels") or {}
    if labels.get(SERVICE_LB_KEY) != SERVICE_LB_ALLOW_VALUE:
        raise ProvisionError(NODE + " is missing " + SERVICE_LB_KEY + "=" + SERVICE_LB_ALLOW_VALUE)


def ensure_worker_label(node):
    labels = node.get("metadata", {}).get("labels") or {}
    if labels.get(WORKER_ROLE_KEY) == WORKER_ROLE_VALUE:
        print(WORKER + " already has " + WORKER_ROLE_KEY + "=" + WORKER_ROLE_VALUE, flush=True)
        return
    print("labeling " + WORKER + " " + WORKER_ROLE_KEY + "=" + WORKER_ROLE_VALUE, flush=True)
    kube("label", "node", WORKER, WORKER_ROLE_KEY + "=" + WORKER_ROLE_VALUE, "--overwrite", capture=True)


def verify_pods():
    result = kube(
        "get", "pods", "--all-namespaces",
        "--field-selector", "spec.nodeName=" + WORKER, "-o", "json", capture=True,
    )
    try:
        pods = json.loads(result.stdout or "{}").get("items", [])
    except json.JSONDecodeError as error:
        raise ProvisionError("could not parse pod JSON: " + str(error))
    names = []
    for pod in pods:
        metadata = pod.get("metadata", {})
        namespace = metadata.get("namespace", "?")
        name = metadata.get("name", "?")
        owners = metadata.get("ownerReferences") or []
        owner_kinds = {owner.get("kind") for owner in owners}
        owner_names = [owner.get("name") or "" for owner in owners]
        if name.startswith("svclb-") or any(owner_name.startswith("svclb-") for owner_name in owner_names):
            raise ProvisionError("ServiceLB pod is running on " + WORKER + ": " + namespace + "/" + name)
        if "DaemonSet" not in owner_kinds:
            raise ProvisionError("application workload is scheduled on " + WORKER + ": " + namespace + "/" + name)
        names.append(namespace + "/" + name)
    return names


def finish_worker(*, timeout=DEFAULT_TIMEOUT):
    version = server_version()
    ensure_server_service_lb_label()
    node = wait_for_node(WORKER, timeout=timeout)
    validate_node(node, version, require_cordoned=False, require_worker_label=False)
    print(WORKER + " is Ready at " + version + " with expected zone and ServiceLB labels", flush=True)
    ensure_cordoned(node)
    ensure_worker_label(node)
    node = get_node(WORKER)
    if node is None:
        raise ProvisionError(WORKER + " disappeared after cordon/label")
    validate_node(node, version, require_cordoned=True, require_worker_label=True)
    pods = verify_pods()
    return version, node, pods


def main():
    os.environ["PATH"] = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
    os.umask(0o077)
    if os.geteuid() != 0:
        raise ProvisionError("run this script with sudo on " + NODE)
    if platform.node().split(".")[0] != NODE:
        raise ProvisionError("run this script with sudo on " + NODE)
    if shutil.which("k3s") is None:
        raise ProvisionError("k3s is not installed on " + NODE)
    version, node, pods = finish_worker()
    labels = node.get("metadata", {}).get("labels") or {}
    print(
        "PASS: " + WORKER + " is Ready, cordoned, labeled " +
        WORKER_ROLE_KEY + "=" + WORKER_ROLE_VALUE +
        ", version " + version +
        ", zone=" + labels.get("topology.kubernetes.io/zone", "?") +
        ", enablelb=" + labels.get("svccontroller.k3s.cattle.io/enablelb", "?") +
        ", pods=" + (", ".join(pods) if pods else "none"),
        flush=True,
    )


if __name__ == "__main__":
    try:
        main()
    except ProvisionError as error:
        print("ERROR: " + str(error), file=sys.stderr, flush=True)
        raise SystemExit(1)
