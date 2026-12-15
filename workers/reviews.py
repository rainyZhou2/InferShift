"""Translate paired terminal and KV evidence into idempotent regional operator reviews."""
import hashlib

from workers.drain import prepared
from workers.evidence import DIGEST, encode, proof
from workers.telemetry import ID, check

PATH = "/v1/routing/resolutions"


def digest(row):
    return "sha256:" + hashlib.sha256(encode(row)).hexdigest()


def attempts(ids, fetch):
    check(type(ids) is list and 0 < len(ids) <= 48 and len(set(ids)) == len(ids))
    rows = []
    for rid in ids:
        check(ID.fullmatch(rid))
        row = fetch(PATH + "?attempt=" + rid)
        check(row.get("RequestID") == rid)
        rows.append(row)
    return rows


def pending_rows(fetch):
    cursor = ""
    for _ in range(256):
        page = fetch(PATH + ("?after=" + cursor if cursor else ""))
        yield from page["Rows"]
        after = page["After"]
        if not after:
            return
        check(ID.fullmatch(after) and after > cursor)
        cursor = after
    raise ValueError("incomplete-pending-scan")


def reviews(raw, normalized, key, fetch):
    check(raw["kind"] == "release.v1" and normalized["kind"] == "drain")
    _, ids = prepared(normalized, proof(key, normalized))
    check(0 < len(ids) <= 4096 and DIGEST.fullmatch(raw["plan"]) and ID.fullmatch(raw["grant"]))
    records = {(r["id"], r["event"]): r for r in raw["records"]}
    binding = [raw[k] for k in ("route", "plan", "grant", "watermark")]
    _, pool, traffic = raw["route"].split("/")
    if len(ids) <= 48 and getattr(fetch, "direct_attempts", False):
        traces = {row["RequestID"]: row for row in attempts(ids, fetch) if row["State"] != "RECONCILED"}
    else:
        traces = {}
        wanted = set(ids)
        for row in pending_rows(fetch):
            if row["RequestID"] in wanted:
                traces[row["RequestID"]] = row
                if len(traces) == len(ids):
                    break
    for rid in ids:
        # A second worker or an interrupted batch may have already committed the review.
        prior = None
        row = traces.get(rid)
        if row is None:
            settled = fetch(PATH + "?id=" + rid)
            prior, row = settled["Review"], settled["Original"]
        check(row["RequestID"] == rid and row["State"] == "HOLD" and row["Plan"] == raw["plan"]
              and row["Class"] == traffic and row["Pool"] == pool and row["At"] < raw["watermark"])
        check(all(records[rid, event]["timeMs"] >= row["At"] * 1000
                  for event in ("gateway.terminal", "engine.kv_released")))
        if "TerminalMS" in row:
            check(type(row["TerminalMS"]) is int
                  and row["TerminalMS"] == records[rid, "gateway.terminal"]["timeMs"])
        body = dict(RequestID=rid, TraceDigest=digest(row), ReleaseDigest=digest(binding),
                    Engine=proof(key, [binding, records[rid, "gateway.terminal"]]),
                    KV=proof(key, [binding, records[rid, "engine.kv_released"]]), Outcome="TERMINATED")
        check(prior is None or prior == body)
        yield PATH, body, None
