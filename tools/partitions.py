import base64
import json
from pathlib import Path
import subprocess
import tempfile

if __package__:
    from . import recovery_export as data
else:
    import recovery_export as data


def verify_signature(key, signature, moves):
    batch = isinstance(moves, list)
    label = b"InferShift/Batch/v1\0" if batch else b"InferShift/Share/v1\0"
    message = label + json.dumps(moves, sort_keys=True, separators=(",", ":")).encode()
    raw = base64.b64decode(signature, validate=True)
    pub = base64.b64decode(key, validate=True)
    if len(raw) != 64 or len(pub) != 32:
        raise ValueError("invalid transfer signature")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "statement").write_bytes(message)
        (root / "key").write_bytes(bytes.fromhex("302a300506032b6570032100") + pub)
        (root / "sig").write_bytes(raw)
        result = subprocess.run(["openssl", "pkeyutl", "-verify", "-rawin", "-pubin",
                                 "-keyform", "DER", "-inkey", "key", "-in", "statement",
                                 "-sigfile", "sig"], cwd=root, capture_output=True, timeout=10,
                                stdin=subprocess.DEVNULL)
        if result.returncode:
            raise ValueError("unverified transfer")


def local_state(manifests, ledger, transfers, batches, issues):
    rows = {}
    for resource in sorted(set(manifests) | set(ledger)):
        try:
            item, budget = manifests[resource], ledger[resource]
            cell = data.identifier(item["Cell"])
            m = item["Manifest"]
            total = data.number(m["Total"], 1)
            members = {data.identifier(k): data.number(v["Units"]) for k, v in m["Members"].items()}
            keys = {base64.b64decode(v["Key"], validate=True) for v in m["Members"].values()}
            if (not 2 <= len(members) <= 256 or len(keys) != len(members) or any(len(k) != 32 for k in keys)
                    or sum(members.values()) != total or cell not in members or data.identifier(m["Resource"]) != resource
                    or budget["Partition"] != data.digest(m)):
                raise ValueError("manifest mismatch")
            share = data.number(budget.get("Share", 0))
            used = data.number(budget["Used"])
            if not used <= share <= total:
                issues.add("invalid-share/" + resource)
            rows[resource] = dict(cell=cell, epoch=data.number(m["Epoch"], 1), total=total,
                                  members=members, share=share, used=used, partition=data.digest(m),
                                  expected=members[cell], moves={})
        except (ValueError, AttributeError, TypeError, KeyError):
            issues.add("partition-conflict/" + resource)
    if len({r["cell"] for r in rows.values()}) > 1:
        issues.add("mixed-cell")
    verified = set()
    for key, value in sorted(transfers.items()):
        try:
            move = value["Move"]
            resource, origin, ident = key.split("/")
            row = rows[resource]
            cell = row["cell"]
            dest = data.identifier(move["To"])
            units = data.number(move["Units"], 1)
            if (move["Resource"] != resource or move["From"] != origin or move["ID"] != data.identifier(ident)
                    or cell not in (origin, dest) or origin == dest or units > row["total"]
                    or origin not in row["members"] or dest not in row["members"]
                    or move["Partition"] != row["partition"]):
                raise ValueError("transfer mismatch")
            pub = manifests[resource]["Manifest"]["Members"][origin]["Key"]
            batch = value.get("Batch", "")
            identity = origin + "/" + ident
            if batch:
                proof = batches[identity]
                moves = proof["Moves"]
                if (batch != data.digest(proof) or move not in moves or proof["Signature"] != value["Signature"]
                        or not 2 <= len(moves) <= 32
                        or [v["Resource"] for v in moves] != sorted({v["Resource"] for v in moves})
                        or any(v["ID"] != ident or v["From"] != origin or v["To"] != dest or
                               transfers[v["Resource"] + "/" + identity]["Batch"] != batch for v in moves)):
                    raise ValueError("incomplete batch")
                if (identity, pub) not in verified:
                    verify_signature(pub, proof["Signature"], moves)
                    verified.add((identity, pub))
            elif cell == dest:
                verify_signature(pub, value["Signature"], move)
            row["expected"] += units if cell == dest else -units
            row["moves"][identity] = dict(origin=origin, dest=dest, units=units, batch=batch,
                                          digest=data.digest(move))
        except (ValueError, AttributeError, TypeError, KeyError):
            issues.add("invalid-transfer/" + key)
    if set(batches) != {identity for identity, _ in verified}:
        issues.add("unmatched-batch")
    for resource, r in rows.items():
        if r.pop("expected") != r["share"]:
            issues.add("balance-mismatch/" + resource)
    return rows


def reconcile(control, peers, issues):
    evidence, partitions = {}, {}
    for index, source in enumerate((control, *peers)):
        rows = source.get("partitions")
        if source.get("format") != 1 or source.get("site") != "control" or rows is None:
            issues.add("missing-partition-inventory")
            continue
        if index:
            if not rows or source["issues"]:
                issues.add("peer-unconfirmed")
            stamp = data.digest(source)
            if stamp in evidence:
                issues.add("duplicate-peer")
            evidence[stamp] = dict(snapshot=source["snapshot"], revision=source["revision"])
        for name, row in rows.items():
            group = partitions.setdefault(name, {})
            if row["cell"] in group:
                issues.add("duplicate-cell/" + name)
            group[row["cell"]] = row
    results = {}
    for name, group in sorted(partitions.items()):
        reference = next(iter(group.values()))
        if set(group) != set(reference["members"]) or any(
                row["partition"] != reference["partition"] or row["epoch"] != reference["epoch"]
                for row in group.values()):
            issues.add("incomplete-membership/" + name)
        pending, seen = {}, set()
        for cell, row in group.items():
            for identity, move in row["moves"].items():
                other = move["dest"] if cell == move["origin"] else move["origin"]
                match = group.get(other, {}).get("moves", {}).get(identity)
                if match != move:
                    if match is None and cell == move["origin"]:
                        pending[identity] = move["units"]
                        issues.add("transfer-in-transit/" + name)
                    else:
                        issues.add("transfer-conflict/" + name)
                else:
                    seen.add(identity)
        balances = {k: dict(share=r["share"], used=r["used"]) for k, r in group.items()}
        outstanding = sum(pending.values())
        if outstanding + sum(r["share"] for r in group.values()) != reference["total"]:
            issues.add("partition-total/" + name)
        results[name] = dict(epoch=reference["epoch"], partition=reference["partition"],
                             total=reference["total"], balances=balances, in_transit=outstanding,
                             pending=pending, settled=sorted(seen))
    return results, evidence
