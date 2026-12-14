"""Review local Helm inputs and ordered rollout.py receipts without contacting a cluster."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
from urllib.parse import urlsplit

import yaml

if __package__:
    from .rollout import fingerprint, inspect_workloads
else:
    from rollout import fingerprint, inspect_workloads


class Blocked(ValueError):
    pass


def read(path, limit=1 << 20):
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if not 0 < len(raw) <= limit:
        raise Blocked("empty or oversized input")
    return raw


def unique(pairs):
    data = dict(pairs)
    if len(data) != len(pairs):
        raise Blocked("duplicate JSON key")
    return data


def load(path):
    result = json.loads(read(path), object_pairs_hook=unique)
    if not isinstance(result, dict):
        raise Blocked("expected a JSON object")
    return result


def local(root, name):
    path = (root / name).resolve()
    if not path.is_relative_to(root):
        raise Blocked("place chart and values inside the plan directory")
    return path


def render(folder, target, values):
    path = folder / "values.yaml"
    path.write_bytes(values)
    return subprocess.run(
        ["helm", "-n", target["namespace"], "template", target["release"],
         folder / "release.tgz", "-f", path],
        env={"PATH": os.environ["PATH"], "HOME": str(folder), "KUBECONFIG": os.devnull},
        stdin=subprocess.DEVNULL, check=True, capture_output=True, timeout=30,
    ).stdout


def role_config(target, manifest):
    configs, modes, deployments = {}, set(), set()
    for doc in yaml.safe_load_all(manifest):
        if not doc:
            continue
        metadata, kind = doc["metadata"], doc["kind"]
        if metadata.get("namespace", target["namespace"]) != target["namespace"]:
            raise Blocked("unexpected namespace in chart")
        name = metadata["name"]
        if kind == "ConfigMap":
            if name in configs:
                raise Blocked("duplicate configuration")
            configs[name] = json.loads(doc["data"]["config.json"], object_pairs_hook=unique)
        elif kind == "Deployment":
            containers = doc["spec"]["template"]["spec"]["containers"]
            args = containers[0]["args"]
            if len(containers) != 1 or args[:1] != ["-mode"] or args.count("-mode") != 1 or args[1] in modes:
                raise Blocked("unexpected deployment role")
            deployments.add(name)
            modes.add(args[1])
        elif kind not in ("PodDisruptionBudget", "Service", "NetworkPolicy"):
            raise Blocked("unexpected resource in control chart")
    expected = {"api", "planner"} if target["role"] == "management" else {"gateway"}
    if modes != expected or configs.keys() != deployments or len(modes) != len(deployments):
        raise Blocked("rendered roles differ from the plan")
    config = next(iter(configs.values()))
    if any(cfg != config for cfg in configs.values()) or config["Guarded"] is not False:
        raise Blocked("only matching non-Guarded configurations can be staged")
    return config


def validate_target(target, index):
    keys = {"role", "context", "namespace", "namespaceUID", "release", "revision", "values"}
    if set(target) != keys or target["role"] != ("management" if index == 0 else "region"):
        raise Blocked("expected one management target followed by regional targets")
    if (any(not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,51}", target[k]) for k in ("namespace", "release"))
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9@_.:/-]{0,254}", target["context"])
            or not re.fullmatch(r"[A-Za-z0-9-]{1,128}", target["namespaceUID"])
            or type(target["revision"]) is not int or not 0 <= target["revision"] < 2**53 - 1):
        raise Blocked("invalid target identity or revision")


def endpoints(config):
    result = set()
    for value in config["Endpoints"]:
        url = urlsplit(value)
        if (url.scheme != "https" or not url.hostname or url.username is not None or url.query
                or url.path not in ("", "/") or url.fragment or not url.port):
            raise Blocked("invalid etcd endpoint")
        result.add((url.hostname.rstrip("."), url.port))
    if not result:
        raise Blocked("missing etcd endpoints")
    return result


def preflight(path):
    plan = load(path)
    if (set(plan) != {"chart", "targets"} or not isinstance(plan["targets"], list)
            or not 2 <= len(plan["targets"]) <= 128):
        raise Blocked("expected a packaged chart and 2 to 128 targets")
    targets = plan["targets"]
    for index, target in enumerate(targets):
        validate_target(target, index)
    for field in ("context", "namespaceUID"):
        if len({row[field] for row in targets}) != len(targets):
            raise Blocked("each cluster needs a distinct context and namespace UID")
    root = path.resolve().parent
    chart = read(local(root, plan["chart"]), 16 << 20)
    rows, databases, audiences = [], set(), set()
    with tempfile.TemporaryDirectory() as directory:
        folder = Path(directory)
        (folder / "release.tgz").write_bytes(chart)
        for target in targets:
            values = read(local(root, target["values"]))
            manifest = render(folder, target, values)
            workloads = inspect_workloads(manifest)
            config = role_config(target, manifest)
            identity = tuple(config[k] for k in ("Trust", "Issuer", "KeyID", "ControllerURI"))
            if not rows:
                management = identity
            elif identity != management:
                raise Blocked("inconsistent management identity or trust generation")
            stores = endpoints(config)
            if databases & stores:
                raise Blocked("different clusters share an etcd endpoint")
            databases.update(stores)
            if target["role"] == "region":
                audience = config["Audience"]
                if not audience or audience in audiences:
                    raise Blocked("missing or repeated regional audience")
                audiences.add(audience)
            base = {k: target[k] for k in ("context", "namespace", "namespaceUID", "release", "revision")}
            digest = fingerprint(*base.values(), chart, values, manifest)
            rows.append(dict(base, workloads=workloads, digest=digest, role=target["role"],
                             action="upgrade" if base["revision"] else "install"))
    return rows


def review(path, reviewed, receipts):
    rows = preflight(path)
    digest = "sha256:" + sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    if reviewed is not None and reviewed != digest:
        raise Blocked("review digest changed")
    if len(receipts) > len(rows) or (receipts and not reviewed):
        raise Blocked("receipts require a reviewed plan and matching targets")
    for row, receipt_path in zip(rows, receipts):
        receipt = load(receipt_path)
        expected = {k: v for k, v in row.items() if k not in ("role", "action")}
        expected.update(changed=True, revision=row["revision"]+1)
        if receipt != expected or receipt["changed"] is not True or type(receipt["revision"]) is not int:
            raise Blocked("receipt does not match the next reviewed deployment")
    result = dict(state="REVIEW_REQUIRED", changed=False, digest=digest, targets=rows)
    for index, row in enumerate(rows):
        row["status"] = "RECEIPT_MATCH" if index < len(receipts) else "PENDING"
    if len(receipts) == len(rows):
        result["state"] = "RECEIPTS_MATCH"
    elif reviewed:
        row = rows[len(receipts)]
        row["status"] = "NEXT"
        result.update(state="AWAITING_RECEIPT", next=row)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("--reviewed", help="digest of the reviewed ordered plan")
    parser.add_argument("--receipt", type=Path, action="append", default=[], help="ordered rollout.py receipt")
    args = parser.parse_args()
    try:
        result = review(args.plan, args.reviewed, args.receipt)
    except Blocked as exc:
        result = dict(state="BLOCKED", changed=False, reason=str(exc))
    except (ValueError, TypeError, OSError, KeyError, AttributeError, IndexError, RecursionError,
            subprocess.SubprocessError, yaml.YAMLError):
        result = dict(state="BLOCKED", changed=False, reason="invalid input or local Helm render failed")
    print(json.dumps(result, sort_keys=True))
    return int(result["state"] == "BLOCKED")


if __name__ == "__main__":
    raise SystemExit(main())
