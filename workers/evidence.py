import hashlib
import hmac
import json
import re
from collections import Counter, defaultdict
from contextlib import closing

from workers.drain import page, prepared
from workers.sources import MAX_STREAMS, normalize, ranges
from workers.telemetry import ID, Journal, check, number, summarize

DIGEST = re.compile("sha256:[a-f0-9]{64}")


def encode(obj):
    return json.dumps(obj, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()


def proof(key, obj):
    return "sha256:" + hmac.digest(key, encode(obj), "sha256").hex()


def task(path, body, revision=None, window=False):
    field = "requestId" if window else "RequestID"
    body[field] = hashlib.sha256(encode([path, body])).hexdigest()[:40]
    return path, body, revision


def signal(v):
    check(ID.fullmatch(v["target"]) and number(v["revision"]) and v["revision"] > 0)
    check(number(v["at"]) and number(v["tokens"]) and number(v["prefixTokens"]))
    check(v["prefix"] == "" or ID.fullmatch(v["prefix"]))
    value = dict(At=v["at"], Tokens=v["tokens"], Prefix=v["prefix"], PrefixTokens=v["prefixTokens"])
    return task("/v1/routing/signals", dict(Target=v["target"], Revision=v["revision"], Signal=value), v["revision"])


def collect(v, key, limits):
    check(all(number(v[k]) for k in ("start", "end", "watermark", "generation")))
    check(0 < v["start"] < v["end"] <= v["watermark"] and v["generation"] > 0)
    check(0 < len(v["streams"]) <= MAX_STREAMS and ID.fullmatch(v["cluster"]))
    groups = defaultdict(list)
    releases, by_class, models = {}, defaultdict(list), defaultdict(Counter)
    seen, owners, work, sequences = set(), {}, set(), set()
    fingerprints = []
    for part in v["streams"]:
        name, target, group, version = part["model"], part["target"], part["group"], part["revision"]
        route = part["route"]
        check(isinstance(route, str))
        names = route.split("/")
        check(len(names) == 3 or len(names) == 2 and names[0] == "protected")
        check(all(ID.fullmatch(k) for k in [name, target, group, *names]) and number(version) and version > 0)
        journal = Journal(":memory:", key)
        with closing(journal.db):
            journal.append(part["events"])
            rows = list(journal.read(part["sources"]))
            check(len(rows) == journal.db.execute("select count(*) from events").fetchone()[0])
        for row in rows:
            seq = row["source"], row["boot"], row["seq"]
            check(seq not in sequences)
            sequences.add(seq)
        ids = {row["logical"] for row in rows}
        jobs = {row["work"] for row in rows if "work" in row}
        check(not seen.intersection(ids) and not work.intersection(jobs))
        seen.update(ids)
        work.update(jobs)
        check(owners.setdefault(target, (version, group, name)) == (version, group, name))
        fingerprints.append(proof(key, [name, target, version, group, route, rows]))
        groups[route].extend(rows)
        by_class[names[-1]].extend(rows)
        releases.setdefault(target, []).extend(rows)
    def summary(rows):
        return summarize(rows, 1000 * v["start"], 1000 * v["end"], 1000 * v["watermark"],
                         limits["TTFTms"], limits["TPOTms"])
    snapshots = {k: summary(rows) for k, rows in releases.items()}
    for target, result in snapshots.items():
        _, _, name = owners[target]
        if result["workloadStatus"] == "OBSERVED":
            models[name].update(Input=result["inputTokens"], Output=result["generatedTokens"])
    digest = proof(key, [v["cluster"], v["generation"], v["start"], v["end"], v["watermark"], sorted(fingerprints)])
    return groups, by_class, owners, models, snapshots, digest, summary


def compile_batch(v, key, fetch):
    v = normalize(v)
    if v["kind"] == "drain":
        yield "/internal/drain", page(*prepared(v, proof(key, v)), fetch), None
        return
    if v["kind"] == "topology":
        fields = {"Cluster", "Pool", "Generation", "Sequence", "Watermark", "Config", "Hardware", "SkewMS",
                  "Resources", "Edges", "Down"}
        check(set(v["reading"]) == fields)
        yield task("/v1/topology", dict(v["reading"]))
        return
    if v["kind"] == "signal":
        yield signal(v)
        return
    check(v["kind"] == "events")
    outputs = set(v["outputs"])
    check(outputs and outputs <= {"usage", "plan", "shadow", "deployment"})
    if "plan" in outputs:
        check(ID.fullmatch(v["plan"]) and type(v["healthy"]) is bool)
        path = "/v1/plans/" + v["plan"]
        req = fetch(path + "/requirements")
        check(req["ID"] == v["plan"] and req["NextEnd"] >= v["end"] and (req["NextEnd"] - v["end"]) % 30 == 0)
    else:
        req = v["limits"]
    start, end, generation, cluster = v["start"], v["end"], v["generation"], v["cluster"]
    groups, by_class, owners, models, snapshots, digest, summary = collect(v, key, req)
    streams = ranges(v)
    observed = all(r["status"] == "OBSERVED" for r in snapshots.values())
    if "usage" in outputs and all(r["workloadStatus"] == "OBSERVED" for r in snapshots.values()):
        counts = [dict(Model=name, **row) for name, row in sorted(models.items()) if sum(row.values())]
        if counts:
            interval = v.get("usageWindow", v)
            a, b = interval["start"], interval["end"]
            check(number(a) and number(b) and 0 < a < b <= v["watermark"])
            times = [row["timeMs"] for rows in groups.values() for row in rows if row["kind"] == "execution"]
            if a*1000 <= min(times) <= max(times) < b*1000:
                yield task("/v1/insights/usage", dict(Cluster=cluster, Version=generation, Start=a,
                           End=b, Models=counts, Streams=streams, SourceDigest=digest,
                           FirstMS=min(times), LastMS=max(times)), generation)
    if "deployment" in outputs and observed:
        check(30 <= end - start <= 300)
        totals = Counter()
        for target, r in snapshots.items():
            totals[owners[target][1]] += r["samples"]
        for target, r in sorted(snapshots.items()):
            version, group, _ = owners[target]
            window = dict(ID=target, Revision=version, From=start, Until=end, GroupRequests=totals[group],
                          Requests=r["samples"], Joint=r["outcomes"].get("good", 0), Errors=r["samples"] - r["delivered"])
            yield task("/v1/compute/windows", dict(Cluster=cluster, Version=generation, Window=window), generation)
    if "plan" in outputs:
        check(end - start == 30)
        check(0 < len(groups) <= 4160)
        evidence = []
        for route, rows in sorted(groups.items()):
            r = summary(rows)
            evidence.append(dict(Route=route, Samples=r["samples"], Delivered=r["delivered"],
                                 Joint=r["outcomes"].get("good", 0), TTFT=r["ttftP99ms"] or 0, TPOT=r["tpotP99ms"] or 0))
        body = dict(planDigest=req["Digest"], streams=streams, endUnix=end, watermark=v["watermark"], sourceDigest=digest,
                    samples=sum(g["Samples"] for g in evidence), delivered=sum(g["Delivered"] for g in evidence),
                    ttftP99ms=max(g["TTFT"] for g in evidence), tpotP99ms=max(g["TPOT"] for g in evidence),
                    mature=observed and sorted(groups) == req["Groups"], resourcesHealthy=v["healthy"], groups=evidence)
        yield task(path + "/windows", body, window=True)
    if "shadow" in outputs and observed:
        check(end - start == 30 and DIGEST.fullmatch(v["snapshot"]))
        classes = []
        for name, rows in sorted(by_class.items()):
            r = summary(rows)
            maximum = max((e.get("outputTokens", 0) for e in rows), default=0)
            classes.append(dict(Class=name, Samples=r["samples"], Good=r["outcomes"].get("good", 0),
                                MaxInput=r["maxInput"], MaxOutput=maximum))
        yield task("/v1/shadow", dict(Cluster=cluster, Generation=generation, End=end, Watermark=v["watermark"],
                                      Snapshot=v["snapshot"], SourceDigest=digest, Classes=classes))
