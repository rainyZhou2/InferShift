from workers.telemetry import ID, check, number

# A window can span 4096 routes plus protected classes, each observed by multiple roles.
MAX_STREAMS = 16384

EVENTS = {
    "client.request": "arrival",
    "gateway.start": "attempt",
    "engine.skipped": "no_execution",
    "engine.work": "execution",
    "client.last_frame": "terminal",
    "client.closed": "terminal",
}


def event(record):
    row = dict(record)
    kind = row.pop("event")
    check(kind in EVENTS and "kind" not in row)
    if EVENTS[kind] == "terminal":
        check((row["outcome"] == "delivered") == (kind == "client.last_frame"))
    row["kind"] = EVENTS[kind]
    return row


def normalize(value):
    check(type(value) is dict and type(value["kind"]) is str)
    if value["kind"] == "inference.v1":
        parts = []
        for stream in value["streams"]:
            part = dict(stream)
            check("events" not in part)
            part["events"] = [event(row) for row in part.pop("records")]
            parts.append(part)
        return dict(value, kind="events", streams=parts)
    if value["kind"] == "release.v1":
        out = dict(value, kind="drain")
        receipts = {}
        for row in out.pop("records"):
            check(set(row) == {"id","event","timeMs","grant"})
            check(row["grant"] == out["grant"] and number(row["timeMs"]) and 0 < row["timeMs"] <= out["watermark"]*1000)
            check(ID.fullmatch(row["id"]) and row["event"] in {"gateway.terminal","engine.kv_released"})
            seen = receipts.setdefault(row["id"], set())
            check(row["event"] not in seen)
            seen.add(row["event"])
        check(all(len(seen) == 2 for seen in receipts.values()))
        out["executions"] = [dict(id=i, terminal=True, released=True) for i in sorted(receipts)]
        return out
    return value


def ranges(value):
    ordered = sorted(row for stream in value["streams"] for row in stream["sources"])
    merged = {}
    for source, boot, first, last in ordered:
        check(number(first) and first > 0)
        pair = source, boot
        if pair in merged:
            check(first == merged[pair]["last"] + 1)
            merged[pair]["last"] = last
        else:
            merged[pair] = dict(source=source, boot=boot, first=first, last=last)
    check(0 < len(merged) <= MAX_STREAMS)
    return list(merged.values())
