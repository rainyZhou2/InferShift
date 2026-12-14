"""Authenticate independent source envelopes before handing off to the bridge."""
import hmac
import os
import re

from workers.evidence import collect, encode
from workers.sources import MAX_STREAMS, normalize, ranges
from workers.telemetry import ID, check, number


def assemble(parts, options, now):
    check(0 < len(parts) <= MAX_STREAMS)
    check(set(options) <= {"outputs", "limits", "snapshot", "plan", "usageWindow"})
    check(set(options["limits"]) == {"TTFTms", "TPOTms"})
    check(all(number(v) and v > 0 for v in options["limits"].values()))
    check(set(options["outputs"]) <= {"deployment", "usage", "plan", "shadow"} and options["outputs"])
    streams, times, identities, watermarks, keys = [], set(), set(), [], set()
    empty = set()
    for part in parts:
        binding, sources = part["binding"], part["sources"]
        check(set(binding) == {"cluster", "pool", "generation", "model", "group", "target", "route", "revision"})
        route = binding["route"].split("/")
        check(len(route) == 2 and route[0] == "protected" or len(route) == 3 and route[1] == binding["pool"])
        check(all(ID.fullmatch(k) for k in route))
        check(all(ID.fullmatch(binding[k]) for k in ("cluster", "pool", "model", "group", "target")))
        check(all(number(binding[k]) and binding[k] > 0 for k in ("generation", "revision")))
        check(set(role for role, _ in sources.values()) == {"client", "gateway", "engine"})
        stream = {k: binding[k] for k in ("route", "model", "group", "target", "revision")}
        records, intervals, seen = [], [], set()
        for envelope in sorted(part["envelopes"], key=lambda v:v["source"]):
            signed = dict(envelope)
            signature = signed.pop("signature")
            check(set(signed) == {"role", "source", "boot", "binding", "start", "end", "watermark", "records", "first", "empty"})
            name, boot = signed["source"], signed["boot"]
            check(ID.fullmatch(name) and ID.fullmatch(boot))
            check(name in sources and name not in seen and signed["binding"] == binding)
            seen.add(name)
            role, secret = sources[name]
            check(len(keys) < MAX_STREAMS and len(secret) >= 32 and secret not in keys and signed["role"] == role)
            keys.add(secret)
            check(hmac.compare_digest(signature, hmac.digest(secret, encode(signed), "sha256").hex()))
            start, end, mark = signed["start"], signed["end"], signed["watermark"]
            check(all(number(n) for n in (start, end, mark)) and 0 < start < end <= mark <= now)
            times.add((start, end))
            identities.add((binding["cluster"], binding["generation"], binding["pool"]))
            watermarks.append(mark)
            rows = signed["records"]
            check(type(rows) is list and len(rows) <= 100000 and signed["empty"] is (not rows))
            empty.add(not rows)
            first = signed["first"]
            check(number(first) and first > 0)
            for i, row in enumerate(rows):
                check(row["source"] == name and row["boot"] == boot and row["seq"] == first + i)
                check(row["event"].startswith(role + "."))
                check(all(re.fullmatch("[a-f0-9]{64}", row[key]) for key in ("logical", "work") if key in row))
            records.extend(rows)
            intervals.append([name, boot, first, first + len(rows)-1])
        check(seen == set(sources))
        streams.append(dict(stream, records=records, sources=intervals))
    check(len(times) == len(identities) == len(empty) == 1)
    start, end = times.pop()
    cluster, generation, _ = identities.pop()
    batch = dict(options, kind="inference.v1", cluster=cluster, generation=generation,
                 start=start, end=end, watermark=min(watermarks), streams=streams)
    return batch, _summarize(batch)


def _summarize(batch):
    check(len(encode(batch)) <= 32000000)
    if all(not part["records"] for part in batch["streams"]):
        return dict(status="OBSERVED", samples=0, startMs=batch["start"]*1000, endMs=batch["end"]*1000,
                    ttftP99ms=None, tpotP99ms=None)
    normalized = normalize(batch)
    ranges(normalized)
    groups, *_, summary = collect(normalized, os.urandom(32), batch["limits"])
    return summary([r for rows in groups.values() for r in rows])


def join(windows):
    """Merge contiguous, authenticated arrival partitions without renumbering or retiming events."""
    check(1 <= len(windows) <= 60)
    if len(windows) == 1:
        return windows[0], _summarize(windows[0])
    first = windows[0]
    streams = [dict(part, records=[], sources=[list(row) for row in part["sources"]]) for part in first["streams"]]
    until = first["start"]
    mark = 0
    for i, window in enumerate(windows):
        check(window["start"] == until and mark <= window["watermark"])
        check(len(window["streams"]) == len(streams))
        check(all(window[k] == first[k] for k in ("generation", "cluster", "limits", "outputs")))
        until, mark = window["end"], window["watermark"]
        for dest, part in zip(streams, window["streams"]):
            check(all(dest[k] == part[k] for k in ("route", "target", "model", "group", "revision")))
            check(len(dest["sources"]) == len(part["sources"]))
            for span, row in zip(dest["sources"], part["sources"]):
                if i:
                    check(span[:2] == row[:2] and span[3] + 1 == row[2])
                    span[3] = row[3]
            dest["records"].extend(part["records"])
    batch = dict(first, end=until, watermark=mark, streams=streams)
    return batch, _summarize(batch)
