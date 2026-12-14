import argparse
import datetime
import hashlib
import json
import math
import re
import statistics
import subprocess
from pathlib import Path


def inspect(context):
    key = hashlib.sha256(context.encode()).hexdigest()[:12]
    try:
        def query(*args):
            result = subprocess.run(
                ["kubectl", "--context", context, "--request-timeout=8s", "get", *args],
                check=True, capture_output=True, text=True, timeout=15, stdin=subprocess.DEVNULL)
            return result.stdout

        uid = query("namespace", "kube-system", "-o", "jsonpath={.metadata.uid}")
        nodes = json.loads(query("nodes", "-o", "json"))["items"]
        if not uid:
            raise ValueError("missing identity")
        zones = set()
        ready = total = 0
        for node in nodes:
            status = node["status"]
            count = int(status["allocatable"].get("nvidia.com/gpu", "0"))
            if count <= 0:
                continue
            total += count
            if not node["spec"].get("unschedulable") and any(
                c["type"] == "Ready" and c["status"] == "True" for c in status["conditions"]
            ):
                ready += count
                zone = node["metadata"]["labels"].get("topology.kubernetes.io/zone")
                if zone:
                    zones.add(zone)
        return dict(context=key, identity=hashlib.sha256(uid.encode()).hexdigest(),
                    readyGPU=ready, allocatableGPU=total, gpuZones=len(zones),
                    status="READY" if ready > 0 and len(zones) >= 3 else "INSUFFICIENT")
    except subprocess.TimeoutExpired:
        return dict(context=key, status="UNVERIFIED", reason="timeout")
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or "").lower()
        code = next((s for s in ["forbidden", "timeout", "unauthorized", "certificate", "credentials",
                                  "unreachable", "no such host"] if s in detail), "query-failed")
        return dict(context=key, status="UNVERIFIED", reason=code)
    except (ValueError, KeyError, TypeError, AttributeError, OSError, subprocess.SubprocessError):
        return dict(context=key, status="UNVERIFIED")


def artifact_valid(root, record):
    if not isinstance(record, dict) or not isinstance(record.get("artifact"), str):
        return False
    name = record["artifact"]
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}", name):
        return False
    path = root / name
    if path.is_symlink() or not path.is_file() or path.stat().st_size == 0:
        return False
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest() == record.get("sha256")


def unique(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("duplicate key")
    return value


def gates(sites, evidence, root=None):
    ids = {s["identity"] for s in sites if s["status"] == "READY"}
    missing = []
    if len(ids) < 3 or len(ids) != len(sites):
        missing.append("independent-gpu-sites")
    if not evidence:
        return missing + ["missing-field-evidence"]
    if not isinstance(evidence, dict) or not isinstance(evidence.get("clusters"), list):
        return missing + ["malformed-evidence"]
    if sorted(ids) != sorted(evidence["clusters"]):
        missing.append("identity-mismatch")
    for i in range(1, 19):
        code = f"F{i:02d}"
        case = evidence["faults"].get(code, {})
        if not root or case.get("passed") is not True or not artifact_valid(root, case):
            missing.append(code)
    for key in ("loadTest", "prediction", "inventory"):
        if not root or not artifact_valid(root, evidence.get(key)):
            missing.append(key)
    events = evidence["incidents"]
    if not isinstance(events, list):
        return missing + ["malformed-incidents"]
    for row in events:
        if not isinstance(row, dict) or not isinstance(row.get("id"), str) or not row["id"].strip():
            return missing + ["malformed-incident"]
        if type(row.get("overload")) is not bool or any(
            type(row.get(k)) not in (int, float) or not 0 <= row[k] <= 2**53 - 1
            for k in ("attainable", "recommended", "goodput")
        ):
            return missing + ["malformed-incident"]
    if len(set(row["id"] for row in events)) != len(events):
        missing.append("duplicate-incident")
    positive = [r for r in events if r["recommended"] > 0]
    feasible = [r for r in events if r["attainable"] > 0]
    if not positive or any(r["overload"] is not False for r in positive) or 1 - math.pow(.05, 1 / len(positive)) >= .01:
        missing.append("overload-confidence")
    if not feasible or sum(r["recommended"] > 0 for r in feasible) < .8 * len(feasible):
        missing.append("coverage")
    if not feasible or statistics.median(r["goodput"] / r["attainable"] for r in feasible) < .9:
        missing.append("goodput")
    limits = {"rpo": 0, "rto": 60, "watermarkP99": 10, "planningP95": 10, "planningP99": 20,
              "auditGaps": 0, "unauthorized": 0, "duplicateGrants": 0, "unconfirmedReleases": 0}
    for field, maximum in limits.items():
        value = evidence.get(field)
        if type(value) not in (int, float) or not 0 <= value <= maximum:
            missing.append(field)
    for field, minimum in {"hours": 24, "burstSec": 300, "peakMultiplier": 3,
                           "gpuMetadata": 80000, "pools": 2000, "logicalRps": 100000}.items():
        value = evidence.get(field)
        if type(value) not in (int, float) or not minimum <= value < math.inf:
            missing.append(field)
    return missing


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--context", action="append", required=True)
    parser.add_argument("--evidence", type=Path)
    args = parser.parse_args()
    sites = [inspect(ctx) for ctx in args.context]
    try:
        data = json.loads(args.evidence.read_text(), object_pairs_hook=unique) if args.evidence else None
        missing = gates(sites, data, args.evidence.parent if args.evidence else None)
    except (TypeError, KeyError, ValueError, OSError, AttributeError, OverflowError):
        missing = ["malformed-evidence"]
    print(json.dumps(dict(time=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                          sites=sites, blockers=missing, writeEnabled=False,
                          verdict="BLOCKED" if missing else "REVIEW_REQUIRED"), indent=2))
    return 2 if missing else 0


if __name__ == "__main__":
    raise SystemExit(main())
