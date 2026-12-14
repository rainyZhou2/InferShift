"""A slice needs a physical parent, an authorized mapping, and an independent readback."""
from collections import Counter
import hmac
import re

from workers.evidence import encode
from workers.telemetry import check, number


def _mapping(rows):
    out = {}
    for row in rows:
        uid, parent, profile = row["UUID"], row["Parent"], row["MIG"]
        check(re.fullmatch("MIG-[A-Za-z0-9-]{1,120}", uid) and uid not in out)
        check(re.fullmatch("GPU-[A-Za-z0-9-]{1,120}", parent))
        check(len(profile) <= 59 and re.fullmatch(r"[1-9][0-9]*g\.[1-9][0-9]*gb", profile))
        out[uid] = parent, profile
    check(out and len({k.lower() for k in out}) == len(out))
    return out


def _visible(text):
    parents, children = set(), []
    parent = None
    for line in text.splitlines():
        physical = re.fullmatch(r"GPU \d+: .+ \(UUID: (GPU-[A-Za-z0-9-]+)\)", line.strip())
        if physical:
            parent = physical[1]
            check(parent not in parents)
            parents.add(parent)
            continue
        child = re.fullmatch(r"MIG\s+(\S+)\s+Device\s+\d+:\s*\(UUID: (MIG-[A-Za-z0-9-]+)\)", line.strip())
        check(child and parent)
        children.append(dict(UUID=child[2], MIG=child[1], Parent=parent))
    return parents, _mapping(children)


def authorized(node, devices):
    config = node["mig"]
    mapped = _mapping(config["slots"])
    check(_mapping(devices) == mapped)
    check(all(number(n) and n > 0 for n in config["allocatable"].values()))
    check(dict(Counter(profile for _, profile in mapped.values())) == config["allocatable"])
    return mapped


def current_mapping(node, claim, now):
    check(type(claim["uid"]) is str and re.fullmatch("[A-Za-z0-9][A-Za-z0-9._-]{0,126}", claim["uid"]))
    check(claim["uid"] == node["uid"] and number(claim["At"]) and claim["At"] > 0)
    check(number(now) and 0 <= now-claim["At"] < 45)
    check(number(claim["generation"]) and number(node["mig"]["generation"]))
    check(claim["generation"] == node["mig"]["generation"] > 0)
    return authorized(node, claim["devices"])


def verified(node, listing, proof, key, now):
    claim = dict(proof)
    signature = claim.pop("signature")
    check(len(key) >= 32 and hmac.compare_digest(signature, hmac.digest(key, encode(claim), "sha256").hex()))
    check(set(claim) == {"At", "uid", "generation", "parents", "devices"})
    physical, visible = _visible(listing)
    check(len(physical) == node["count"] and visible == current_mapping(node, claim, now))
    check(set(claim["parents"]) == {p for p, _ in visible.values()})
    check(all(number(n) and n <= 100 for n in claim["parents"].values()))
    for row in claim["devices"]:
        check(set(row) == {"UUID", "Parent", "MIG", "MemoryMiB", "UsedMiB", "Util", "Healthy"})
        check(all(number(row[k]) for k in ("MemoryMiB", "UsedMiB", "Util")))
        check(0 < row["MemoryMiB"] and row["UsedMiB"] <= row["MemoryMiB"])
        check(type(row["Healthy"]) is bool and row["Util"] <= 100)
    return claim


def attach(cards, claim):
    parent = {c["UUID"]: c for c in cards}
    total = Counter()
    for row in claim["devices"]:
        check(row["Parent"] in parent)
        gpu = parent[row["Parent"]]
        total[row["Parent"]] += row["MemoryMiB"]
        check(total[row["Parent"]] <= gpu["MemoryMiB"])
        cards.append(dict(row, SKU=gpu["SKU"], NUMA=gpu["NUMA"], NVLink=[],
                          Healthy=gpu["Healthy"] and row["Healthy"]))
    check(len(cards) <= 256)
