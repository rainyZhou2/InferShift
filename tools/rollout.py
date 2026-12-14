"""Check a packaged chart against one explicit cluster, then optionally install or upgrade it."""

import argparse
import hashlib
import hmac
import json
from pathlib import Path
import re
import subprocess
import tempfile

import yaml


def fingerprint(context, namespace, uid, release, revision, chart, values, render):
    h = hashlib.sha256()
    for part in [json.dumps([context, namespace, uid, release, revision]).encode(), chart, values, render]:
        h.update(len(part).to_bytes(8, "big"))
        h.update(part)
    return "sha256:" + h.hexdigest()


def inspect_workloads(render):
    workloads = []
    for doc in yaml.safe_load_all(render):
        if not doc:
            continue
        kind = doc.get("kind")
        if kind == "Secret" or "helm.sh/hook" in doc.get("metadata", {}).get("annotations", {}):
            raise ValueError("provision credentials separately and use a chart without hooks")
        if kind not in ("Deployment", "StatefulSet", "DaemonSet"):
            continue
        try:
            pod = doc["spec"]["template"]["spec"]
            name = doc["metadata"]["name"]
            containers = pod["containers"]
        except KeyError as exc:
            raise ValueError("incomplete workload") from exc
        if not containers:
            raise ValueError("empty pod")
        for container in containers + pod.get("initContainers", []):
            image = container["image"]
            relative = image.rsplit("/", 1)[-1]
            if ".invalid/" in image or relative.endswith(":latest") or ":" not in relative:
                raise ValueError("replace sample image and use a version tag or digest")
        workloads.append(kind.lower() + "/" + name)
    if not workloads:
        raise ValueError("no workloads rendered")
    return workloads


def run(*args, data=None, timeout=90):
    return subprocess.run(args, input=data, check=True, stdout=subprocess.PIPE,
                          timeout=timeout).stdout


def rollout(o):
    if not all(re.fullmatch("[a-z0-9][a-z0-9-]{0,51}", value) for value in (o.namespace, o.release)):
        raise ValueError("invalid release or namespace")
    kube = ["kubectl", "--kubeconfig", o.kubeconfig, "--context", o.context, "-n", o.namespace]
    helm = ["helm", "--kubeconfig", o.kubeconfig, "--kube-context", o.context, "-n", o.namespace]
    uid = run(*kube, "get", "namespace", o.namespace, "-o", "jsonpath={.metadata.uid}").decode()
    if not uid:
        raise ValueError("missing namespace identity")

    def revision():
        items = json.loads(run(*helm, "list", "--filter", "^" + o.release + "$", "-o", "json"))
        if not items:
            return 0
        if len(items) != 1 or items[0]["name"] != o.release or items[0]["status"] != "deployed":
            raise ValueError("inspect unresolved release before continuing")
        return int(items[0]["revision"])

    current = revision()
    with tempfile.TemporaryDirectory() as tmp:
        chart, values = Path(tmp) / "release.tgz", Path(tmp) / "values.yaml"
        chart.write_bytes(o.chart.read_bytes())
        values.write_bytes(o.values.read_bytes())
        flags = [o.release, chart, "-f", values]
        render = run(*helm, "template", *flags)
        workloads = inspect_workloads(render)
        run(*kube, "apply", "--dry-run=server", "-f", "-", data=render)
        digest = fingerprint(o.context, o.namespace, uid, o.release, current,
                             chart.read_bytes(), values.read_bytes(), render)
        result = dict(context=o.context, namespace=o.namespace, namespaceUID=uid, release=o.release,
                      revision=current, workloads=workloads, digest=digest, changed=False)
        if o.execute is None:
            return result
        if not hmac.compare_digest(o.execute, digest) or current != revision():
            raise ValueError("target, release revision or payload changed, repeat preflight")
        if run(*kube, "get", "namespace", o.namespace, "-o", "jsonpath={.metadata.uid}").decode() != uid:
            raise ValueError("namespace replaced")
        action = "upgrade" if current else "install"
        run(*helm, action, *flags, "--wait", "--timeout", "5m", timeout=350)
        for resource in workloads:
            run(*kube, "rollout", "status", resource, "--timeout=90s", timeout=100)
        if revision() != current + 1:
            raise ValueError("concurrent release change")
        result.update(revision=current + 1, changed=True)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("chart", "values", "kubeconfig"):
        parser.add_argument("--" + arg, type=Path, required=True)
    for arg in ("context", "namespace", "release"):
        parser.add_argument("--" + arg, required=True)
    parser.add_argument("--execute", help="exact digest of the reviewed preflight")
    print(json.dumps(rollout(parser.parse_args()), sort_keys=True))


if __name__ == "__main__":
    main()
