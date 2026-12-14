import argparse
import base64
import json
import os
from pathlib import Path
import subprocess
import tempfile

if __package__:
    from . import partitions, recovery_export as data
else:
    import partitions, recovery_export as data


def _route(name, control, region):
    issues = []
    if not control or not region:
        issues.append("missing-control" if not control else "missing-region")
    elif region["order"] > control["order"]:
        issues.append("region-ahead")
    elif region["order"] < control["order"]:
        issues.append("control-ahead")
    elif (control["digest"] != region["digest"]
          or control.get("signed_digest") != region.get("signed_digest")):
        issues.append("same-order-conflict")
    elif control.get("group") != region.get("group"):
        issues.append("activation-conflict")
    if region:
        if region["tickets"] != region["active"]:
            issues.append("ticket-count-mismatch")
        if region["frozen"]:
            issues.append("frozen")
        if region["rps"] or region["active"] or not region["drained"]:
            issues.append("undrained")
        elif region["proof_required"] and not region["proof"]:
            issues.append("missing-drain-proof")
    floor = max(row["order"] for row in (control, region) if row)
    return dict(route=name, control=control, region=region, floor=floor, issues=issues)


def compare(control, regions, policy, peers=()):
    if control["site"] != "control":
        raise ValueError("wrong control inventory")
    sites = {data.identifier(site) for site in policy["sites"]}
    if not sites or "control" in sites or len(sites) != len(policy["sites"]):
        raise ValueError("invalid expected sites")
    by_site = {}
    for item in regions:
        site = item["site"]
        if site not in sites or by_site.setdefault(site, item) != item:
            raise ValueError("unknown site or conflicting duplicate inventory")
    issues = set(control["issues"])
    peers = tuple(peers)
    shares, peer_sources = partitions.reconcile(control, peers, issues)
    fences = policy.get("writer_fences", {})
    if fences and (set(fences) != sites | {"control"} or
                   any(data.checked_digest(v) != v for v in fences.values())):
        issues.add("incomplete-writer-fences")
    if not control["routes"]:
        issues.add("missing-control-watermarks")
    regional = {}
    for site in sorted(sites):
        source = by_site.get(site)
        if not source:
            issues.add("missing-site/" + site)
            continue
        if not source["routes"]:
            issues.add("missing-watermarks/" + site)
        issues.update(issue + "/" + site for issue in source.get("issues", []))
        if source["unresolved"] or source["orphan_tickets"]:
            issues.add("unresolved-executions/" + site)
        for key, mark in source["marks"].items():
            domain = key.rpartition("/")[0] + "/"
            expected = control.get("marks", {}).get(key, {})
            version = control["policies"].get(domain, 0)
            if (mark["generation"] > control["versions"].get(key, 0)
                    or mark["policy"] > version):
                issues.add("router-ahead/" + site)
            if (not expected or mark.get("plan") != expected.get("plan")
                    or mark.get("group") != expected.get("group")
                    or mark["policy"] == version and (not expected.get("policy_digest")
                        or mark.get("policy_digest") != expected["policy_digest"])):
                issues.add("router-conflict/" + site)
        for route, record in source["routes"].items():
            if route.partition("/")[0] != site:
                raise ValueError("route in wrong site")
            regional[route] = record
    sources = [control] + [by_site[k] for k in sorted(by_site)]
    if any(row["format"] != 1 for row in sources):
        raise ValueError("unsupported format")
    if any(row.get("storage") != data.LAYOUT for row in (*sources, *peers)):
        issues.add("inventory-reexport-required")
    next_trust = data.number(policy["next_trust"], 1)
    next_key = data.checked_digest(policy["next_key"])
    next_key_id = data.identifier(policy["next_key_id"])
    floor = max(data.number(policy["trust_floor"], 1), data.number(control.get("observed_trust", 0)),
                *(data.number(v["trust"], 1) for v in sources))
    if next_key_id in control.get("key_ids", []):
        issues.add("old-key-id")
    if any(next_key == v["key"] for v in sources):
        issues.add("old-key")
    rows = []
    for name in sorted(set(control["routes"]) | set(regional)):
        row = _route(name, control["routes"].get(name), regional.get(name))
        rows.append(row)
        floor = max(floor, data.number(row["floor"][0], 1))
        for record in (row["control"], row["region"]):
            if record and record["key_id"] == next_key_id:
                issues.add("old-key-id")
        for issue in row["issues"]:
            if issue != "undrained" or not control["fences"].get(name, {}).get("owner"):
                issues.add(issue + "/" + name)
    if next_trust <= floor:
        issues.add("trust-not-increased")
    action = "HOLD" if issues else "TIGHTEN_ONLY" if control["reserved"] else "ISOLATED_RESTORE"
    return dict(format=1, partitions=shares, peers=peer_sources, writer_fences=fences, operator=data.identifier(policy["operator"]), action=action, allow_expansion=False,
                sites=sorted(sites), sources={v["site"]: data.digest(v) for v in sources},
                trust_floor=floor, next_trust=next_trust, next_key=next_key, next_key_id=next_key_id,
                reserved=control["reserved"], routes=rows, issues=sorted(issues))


def _statement(report, reviewer):
    if (report["format"] != 1 or report["operator"] == data.identifier(reviewer)
            or report["action"] not in {"TIGHTEN_ONLY", "ISOLATED_RESTORE"} or report["issues"]
            or report["allow_expansion"] is not False or report["next_trust"] <= report["trust_floor"]):
        raise ValueError("report is blocked or independent review required")
    return dict(context="InferShift/recovery/v1", reviewer=reviewer, report=data.digest(report))


def _signature(statement, key, signature=None):
    with tempfile.TemporaryDirectory() as directory:
        message = Path(directory) / "message"
        message.write_bytes(data.digest(statement).encode())
        args = ["openssl", "pkeyutl", "-rawin", "-inkey", key, "-in", message]
        if signature is None:
            args.append("-sign")
        else:
            sigfile = Path(directory) / "signature"
            sigfile.write_bytes(base64.b64decode(signature, validate=True))
            args.extend(["-verify", "-pubin", "-sigfile", sigfile])
        try:
            return subprocess.run(args, check=True, capture_output=True, stdin=subprocess.DEVNULL,
                                  timeout=10).stdout
        except subprocess.CalledProcessError as exc:
            raise ValueError("invalid signature or key") from exc


def approve(report, reviewer, private_key):
    statement = _statement(report, reviewer)
    return dict(statement, signature=base64.b64encode(_signature(statement, private_key)).decode())


def verify(report, approval, reviewer, public_key):
    statement = _statement(report, reviewer)
    if dict(statement, signature=approval["signature"]) != approval:
        raise ValueError("review context or report changed")
    _signature(statement, public_key, approval["signature"])


def _write(path, data):
    raw = (json.dumps(data, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as output:
        try:
            output.write(raw)
            output.flush()
            os.fsync(output.fileno())
            os.link(output.name, path)
        finally:
            os.unlink(output.name)


def _read(path):
    return data.loads(path.read_bytes())


def main():
    parser = argparse.ArgumentParser(description="Detached recovery review. Never writes to a service.")
    commands = parser.add_subparsers(dest="command", required=True)
    export = commands.add_parser("export")
    for flag, kind in (("site", str), ("snapshot", Path), ("snapshot-digest", str), ("dump", Path),
                       ("dump-digest", str), ("trust", int), ("key", str), ("output", Path)):
        export.add_argument("--" + flag, type=kind, required=True)
    for name in ("report", "approve", "verify"):
        command = commands.add_parser(name)
        command.add_argument("--control", type=Path, required=True)
        command.add_argument("--peer", type=Path, action="append", default=[])
        command.add_argument("--region", type=Path, action="append", default=[])
        command.add_argument("--policy", type=Path, required=True)
        if name != "verify":
            command.add_argument("--output", type=Path, required=True)
        if name != "report":
            command.add_argument("--reviewer", required=True)
            command.add_argument("--report", type=Path, required=True)
        if name == "approve":
            command.add_argument("--private-key", type=Path, required=True)
        if name == "verify":
            command.add_argument("--public-key", type=Path, required=True)
            command.add_argument("--approval", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "export":
        output = data.export(args.snapshot, args.snapshot_digest, args.dump, args.dump_digest,
                             args.site, args.trust, args.key)
    else:
        report = compare(_read(args.control), [_read(p) for p in args.region], _read(args.policy),
                         [_read(p) for p in args.peer])
        if args.command != "report" and _read(args.report) != report:
            raise ValueError("report does not match the supplied inventories")
        if args.command == "verify":
            verify(report, _read(args.approval), args.reviewer, args.public_key)
            print("Verified", report["action"], data.digest(report))
            return
        output = report if args.command == "report" else approve(report, args.reviewer, args.private_key)
    _write(args.output, output)
    print(data.digest(output), output.get("action", ""))
    if output.get("action") == "HOLD":
        raise SystemExit(2)


if __name__ == "__main__":
    try:
        main()
    except (AttributeError, IndexError, KeyError, OSError, RecursionError, TypeError, ValueError,
            subprocess.SubprocessError) as error:
        raise SystemExit("Recovery review failed: " + str(error)) from error
