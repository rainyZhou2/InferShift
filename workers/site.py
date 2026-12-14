"""Node acquisition and pool aggregation. No cluster credentials or mutation APIs."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import itertools
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time

from workers.evidence import encode
from workers.site_events import assemble, join
from workers.sources import MAX_STREAMS
from workers.site_metrics import metrics, scan
from workers.site_mig import authorized
from workers.site_transport import auth, confirm_runtime, origin, request
from workers.telemetry import ID, check, load, number


def read(path, limit=1048576):
    check(not path.is_symlink() and path.is_file())
    with path.open("rb") as f:
        data = f.read(limit + 1)
    check(len(data) <= limit)
    return load(data)


def publish(path, data, immutable=False):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
        try:
            f.write(data)
            os.fchmod(f.fileno(), 0o640)
            f.flush()
            os.fsync(f.fileno())
            if immutable:
                try:
                    os.link(tmp, path)
                except FileExistsError:
                    check(not path.is_symlink() and path.stat().st_size == len(data) and path.read_bytes() == data)
            else:
                os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def secret(directory, name):
    check(re.fullmatch("[A-Za-z0-9][A-Za-z0-9._-]{0,126}", name))
    key = (directory / (name + ".key")).read_bytes()
    check(32 <= len(key) <= 4096)
    return key


def node_cycle(config, args):
    node = config["node"]
    check(re.fullmatch("[A-Za-z0-9][A-Za-z0-9._-]{0,126}", node["uid"]))
    destination = args.nodes / (node["uid"] + ".json")
    try:
        key = secret(args.credentials, node["uid"])
        evidence = {}
        if "mig" in node:
            check(args.partitions is not None)
            partition_key = secret(args.credentials, node["uid"] + ".mig")
            check(partition_key != key)
            evidence = dict(proof=read(args.partitions), key=partition_key)
        reading = scan(node, **evidence)
        report = dict(cluster=config["cluster"], pool=config["pool"], node=node, reading=reading)
        report["signature"] = hmac.digest(key, encode(report), "sha256").hex()
        publish(destination, encode(report))
    except BaseException:
        destination.unlink(missing_ok=True)
        raise
    return dict(status="OBSERVED", at=reading["At"], devices=len(reading["Devices"]))


def devices(config, args, now, credentials):
    check(0 < len(config["nodes"]) <= 4096)
    by_id, reports, keys = set(), {}, set()
    for node in config["nodes"]:
        uid = node["uid"]
        key = credentials[uid]
        check(key not in keys and uid not in reports)
        keys.add(key)
        body = read(args.nodes / (uid + ".json"))
        signature = body.pop("signature")
        check(hmac.compare_digest(signature, hmac.digest(key, encode(body), "sha256").hex()))
        check(body["node"] == node and body["cluster"] == config["cluster"] and body["pool"] == config["pool"])
        reports[uid] = report = body["reading"]
        check(number(report["At"]) and 0 <= now-report["At"] < 45)
        children = [v for v in report["Devices"] if v["Parent"]]
        check(len(report["Devices"])-len(children) == node["count"] > 0)
        if "mig" in node:
            authorized(node, children)
        else:
            check(not children)
        for card in report["Devices"]:
            key = card["UUID"].lower()
            check(key not in by_id and card["SKU"] == node["sku"])
            by_id.add(key)
    return reports


def scrape(target, context, headers):
    uri = origin(target["endpoint"])
    for path, limit in (("/health", 16384), ("/metrics", 4194304)):
        with request(uri, context, headers, path, 2) as response:
            confirm_runtime(target, response)
            size = response.length
            check(response.chunked or size is not None)
            raw = response.read(limit + 1)
            check(len(raw) <= limit and (size is None or len(raw) == size))
    return metrics(target, raw.decode())


def engines(config, args):
    targets = config["engines"]
    check(0 < len(targets) <= 32)
    check({v["target"] for v in targets} == {s["binding"]["target"] for s in config["streams"]})
    for target in targets:
        if "runtime" in target:
            check(all(s["binding"]["revision"] == target["runtime"]["revision"] for s in config["streams"]
                      if s["binding"]["target"] == target["target"]))
    check(len({origin(v["endpoint"]).netloc.lower() for v in targets}) == len(targets))
    context, headers = auth(args.credentials, "metrics.token")
    with ThreadPoolExecutor(max_workers=8) as pool:
        jobs = [pool.submit(scrape, t, context, headers) for t in targets]
        return [j.result() for j in jobs]


def _batch(config, args, start, now, credentials, previous):
    parts, names = [], {n["uid"] for n in config["nodes"]}
    following = {}
    size = 0
    for stream in config["streams"]:
        binding = stream["binding"]
        check(binding["cluster"] == config["cluster"] and binding["pool"] == config["pool"])
        rows, sources = [], {}
        for name, role in stream["sources"].items():
            check(ID.fullmatch(name) and name not in names and len(names) < len(config["nodes"]) + MAX_STREAMS)
            names.add(name)
            sources[name] = role, credentials[name]
            path = args.sealed / f"{start}-{name}.json"
            size += path.stat().st_size
            check(size <= 32000000)
            value = read(path, 32000000)
            check(value["start"] == start and value["source"] == name)
            if previous is not None:
                boot, first, watermark = previous[name]
                check(value["boot"] == boot and value["first"] == first and value["watermark"] >= watermark)
            following[name] = [value["boot"], value["first"] + len(value["records"]), value["watermark"]]
            rows.append(value)
        parts.append(dict(binding=binding, sources=sources, envelopes=rows))
    batch, result = assemble(parts, config["options"], now)
    return batch, result, following


def heartbeat(cards, engines, summary, at):
    check(summary["status"] == "OBSERVED")
    ttft, tpot = summary["ttftP99ms"], summary["tpotP99ms"]
    check(ttft is None or 0 < ttft <= 3600000)
    check(tpot is None or 0 < tpot <= 3600000)
    physical = [card for card in cards if not card["Parent"]]
    return dict(At=at, GPUs=len(physical), Util=math.ceil(sum(v["Util"] for v in physical) / len(physical)),
                KV=max(v["kv_percent"] for v in engines),
                RPS=math.ceil(summary["samples"]*1000 / (summary["endMs"]-summary["startMs"])),
                TTFT=ttft or 0, TPOT=tpot or 0, Latency="MISSING" if ttft is None else ("SINGLE_TOKEN" if tpot is None else "MEASURED"),
                Active=sum(v["running"] + v["queued"] for v in engines),
                Healthy=all(v["Healthy"] for v in cards), Drained=False, Peers=[])


def prometheus(config, reports, sample):
    if sample["Latency"] != "MEASURED" or any("mig" in n for n in config.get("nodes", [])) or any(
            c["Parent"] for r in reports.values() for c in r["Devices"]):
        return b""
    labels = dict(cluster=config["cluster"], inference_pool=config["pool"])
    lines = []

    def append(tags, **values):
        for field, value in values.items():
            pairs = dict(tags, field=field)
            check(all(re.fullmatch("[A-Za-z0-9._,-]*", v) for v in pairs.values()))
            tags_text = ",".join(f'{k}="{v}"' for k, v in pairs.items())
            lines.append(f"infershift_site_v1{{{tags_text}}} {int(value)}\n")

    append(labels, sample_unixtime=sample["At"], gpu_count=sample["GPUs"], util_percent=sample["Util"],
           kv_percent=sample["KV"], rps=sample["RPS"], ttft_ms=sample["TTFT"], tpot_ms=sample["TPOT"],
           active=sample["Active"], healthy=sample["Healthy"], drained=sample["Drained"])
    for uid, report in sorted(reports.items()):
        for device in report["Devices"]:
            tags = dict(labels, node_uid=uid, device_uuid=device["UUID"], sku=device["SKU"],
                        numa=device["NUMA"], nvlink=",".join(device["NVLink"]))
            append(tags, sample_unixtime=report["At"], memory_mib=device["MemoryMiB"],
                   used_mib=device["UsedMiB"], util_percent=device["Util"], healthy=device["Healthy"], whole=1)
    return "".join(lines).encode()


def pool_cycle(config, args):
    now = int(time.time())
    check(0 < len(config["streams"]) <= MAX_STREAMS and number(config["firstStart"]) and config["firstStart"] > 0)
    check(0 < len(config["nodes"]) <= 4096)
    names = [n["uid"] for n in config["nodes"]] + [k for s in config["streams"] for k in s["sources"]]
    check(len(names) == len(set(names)) <= len(config["nodes"]) + MAX_STREAMS)
    credentials = {k: secret(args.credentials, k) for k in names}
    check(len(set(credentials.values())) == len(credentials))
    cursor = args.output / "cursor.json"
    fingerprint = hashlib.sha256(encode(config)).hexdigest()
    start = config["firstStart"]
    previous = frontier = None
    if cursor.exists():
        previous = read(cursor, 4 << 20)
        check(previous["config"] == fingerprint)
        start = previous["start"]
        following = previous["end"]
        first = next(iter(config["streams"][0]["sources"]), "")
        check(ID.fullmatch(first))
        if "sources" in previous and (args.sealed / f"{following}-{first}.json").exists():
            start = following
            frontier = previous["sources"]
    period = config.get("bridgeSeconds", 30)
    check(number(period) and 1 <= period <= 300)
    outputs = config["options"]["outputs"]
    if "plan" in outputs or "shadow" in outputs:
        check(period == 30)
    if "deployment" in outputs:
        check(period >= 30)
    first = next(iter(config["streams"][0]["sources"]), "")
    check(ID.fullmatch(first))
    windows = []
    point = start
    size = 0
    while True:
        part, result, frontier = _batch(config, args, point, now, credentials, frontier)
        windows.append(part)
        size += len(encode(part))
        check(size <= 32000000 and len(windows) <= 60)
        point = part["end"]
        check(point <= start + period)
        if point == start + period or not (args.sealed / f"{point}-{first}.json").exists():
            break
    reports = devices(config, args, now, credentials)
    counters = engines(config, args)
    cards = [card for r in reports.values() for card in r["Devices"]]
    at = min(part["start"], *(r["At"] for r in reports.values()))
    check(0 <= int(time.time())-at < 45)
    if point == start + period:
        batch, aggregate = join(windows)
        digest = hashlib.sha256(encode(batch)).hexdigest()
        if previous and previous["start"] == start:
            check(previous["digest"] == digest)
        else:
            if "plan" in outputs:
                check("healthy" not in config["options"])
                batch.update(healthy=all(c["Healthy"] for c in cards))
            else:
                check(aggregate["status"] == "OBSERVED")
            filename = f"site-{start:016d}-{config['cluster']}-{config['pool']}.json"
            dest = args.inbox / filename
            if not dest.exists():
                check(sum(1 for _ in itertools.islice(args.inbox.glob("*.json"), 4096)) < 4096)
            if aggregate["samples"]:
                publish(dest, encode(batch), immutable=True)
        publish(cursor, encode(dict(config=fingerprint, start=start, end=batch["end"], digest=digest,
                                    sources=frontier)))
    sample = heartbeat(cards, counters, result, at)
    check(sample["Active"] <= 10**9)
    # Fleet permits replay at one timestamp only with an identical heartbeat.
    last = args.output / "last-heartbeat.json"
    if last.exists():
        pinned = read(last)
        check(pinned["At"] <= at)
        if pinned["At"] == at:
            check(all(pinned[k] == sample[k] for k in ("Healthy", "GPUs", "RPS", "TPOT", "TTFT", "Latency")))
            sample = pinned
    snapshot = encode(dict(Cluster=config["cluster"], Pool=config["pool"], Sample=sample, Nodes=reports))
    check(len(snapshot) <= 8 << 20)
    publish(last, encode(sample))
    text = prometheus(config, reports, sample)
    publish(args.output / "annotations.json", encode(reports))
    publish(args.output / "sample.json", encode(sample))
    publish(args.output / "infershift.prom", text)
    publish(args.output / "agent.json", snapshot)
    return dict(status="OBSERVED", at=at, engines=counters, window=result, latency=sample["Latency"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["node", "pool"])
    for name in ("config", "credentials", "nodes", "sealed", "output", "inbox", "partitions"):
        parser.add_argument("--" + name, required=name in ("config", "credentials", "nodes"), type=Path)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--interval", type=int, default=5, choices=range(1, 31))
    args = parser.parse_args()
    if args.mode == "pool" and not (args.output and args.sealed and args.inbox):
        parser.error("pool requires --output --sealed --inbox")
    os.umask(0o027)
    stopped = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_:stopped.set())
    signal.signal(signal.SIGINT, lambda *_:stopped.set())
    while not stopped.is_set():
        try:
            config = load(args.config.read_bytes())
            check(ID.fullmatch(config["cluster"]) and ID.fullmatch(config["pool"]))
            cycle = node_cycle if args.mode == "node" else pool_cycle
            result = cycle(config, args)
        except (ValueError, KeyError, TypeError, OSError, AttributeError, IndexError, OverflowError,
                subprocess.SubprocessError, RecursionError) as exc:
            result = dict(status="UNKNOWN", reason=type(exc).__name__)
            if args.mode == "pool":
                (args.output / "agent.json").unlink(missing_ok=True)
                publish(args.output / "infershift.prom", b"")
                (args.output / "sample.json").unlink(missing_ok=True)
                (args.output / "annotations.json").unlink(missing_ok=True)
        print(encode(result).decode(), flush=True)
        if args.once:
            return 0 if result["status"] == "OBSERVED" else 2
        stopped.wait(args.interval)


if __name__ == "__main__":
    sys.exit(main())
