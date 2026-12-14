"""Normalize vendor metrics and topology at the read-only acquisition boundary."""
import csv
from decimal import Decimal
import math
import re
import subprocess
import time

from workers.site_mig import attach, verified
from workers.telemetry import check, number

GPU_FIELDS = ("index,uuid,name,memory.total,memory.used,utilization.gpu,"
              "mig.mode.current,mig.mode.pending,ecc.errors.uncorrected.volatile.total")
METRICS = {
    "vllm": ("vllm", "kv_cache_usage_perc", "num_requests_running", "num_requests_waiting"),
    "vllm-legacy": ("vllm", "gpu_cache_usage_perc", "num_requests_running", "num_requests_waiting"),
    "sglang": ("sglang", "token_usage", "num_running_reqs", "num_queue_reqs"),
}
LABEL = re.compile(r'\s*([a-zA-Z_]\w*)\s*=\s*"((?:[^"\\]|\\["\\n])*)"\s*(,|$)')
VALUE = re.compile(r"\+?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]{1,5})?")


def _topology(text, ids):
    lines = [s.split() for s in text.splitlines() if s.strip()]
    check(lines and "CPU" in lines[0] and "NUMA" in lines[0])
    columns = lines[0][:lines[0].index("CPU")]
    check(len(columns) == len(set(columns)) and set(ids) == {v for v in columns if v.startswith("GPU")})
    slots = {name: i + 1 for i, name in enumerate(columns) if name in ids}
    numa, links = {}, {}
    for line in lines[1:]:
        name = line[0]
        if name == "Legend:":
            break
        if not name.startswith("GPU"):
            continue
        check(name in ids and name not in links and len(line) >= len(columns) + 3)
        check(line[slots[name]] == "X")
        affinity = line[len(columns) + 2]
        check(affinity == "N/A" or re.fullmatch("[0-9]+", affinity))
        numa[name] = "" if affinity == "N/A" else affinity
        links[name] = {}
        for other, index in slots.items():
            if other != name:
                connection = line[index]
                check(re.fullmatch(r"NV[1-9][0-9]*|SYS|NODE|PHB|PXB|PIX|SOC", connection))
                links[name][other] = connection
    check(set(links) == set(ids))
    for name, peers in links.items():
        check(all(links[peer][name] == link for peer, link in peers.items()))
        yield name, numa[name], sorted(ids[peer] for peer, link in peers.items() if link.startswith("NV"))


def inventory(node, readings, topology, at, partitions=None):
    check(("mig" in node) == (partitions is not None))
    check(number(at) and at > 0 and number(node["count"]) and 1 <= node["count"] <= 256)
    check(re.fullmatch("[A-Za-z0-9][A-Za-z0-9._-]{0,62}", node["sku"]))
    cards, seen = {}, set()
    for row in csv.reader(readings.splitlines(), skipinitialspace=True):
        check(len(row) == 9)
        index, uid, model, memory, used, util, mig, pending, ecc = [v.strip() for v in row]
        check(re.fullmatch("GPU-[a-zA-Z0-9-]{1,120}", uid) and uid.lower() not in seen)
        if partitions and uid in partitions["parents"]:
            check(mig == pending == "Enabled")
            util = str(partitions["parents"][uid])
        else:
            check(mig == pending == "Disabled")
        check(all(re.fullmatch("[0-9]{1,16}", v) for v in (index, memory, used, util, ecc)))
        check(model == node["name"])
        check(0 < int(memory) <= 2**26 and int(used) <= int(memory) and int(util) <= 100)
        slot = "GPU" + index
        check(slot not in cards)
        seen.add(uid.lower())
        cards[slot] = dict(UUID=uid, SKU=node["sku"], MemoryMiB=int(memory), UsedMiB=int(used),
                           Util=int(util), Healthy=int(ecc) == 0, Parent="", MIG="")
    check(len(cards) == node["count"])
    for name, numa, links in _topology(topology, {k: v["UUID"] for k, v in cards.items()}):
        check(len(links) <= 64)
        cards[name].update(NUMA=numa, NVLink=links)
    devices = sorted(cards.values(), key=lambda card:card["UUID"])
    if partitions:
        attach(devices, partitions)
        at = min(at, partitions["At"])
    return dict(At=at, Devices=devices)


def scan(node, executable="nvidia-smi", *, proof=None, key=None):
    def query(*args):
        result = subprocess.run([executable, *args], check=True, timeout=4, stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        check(len(result.stdout) <= 1048576)
        return result.stdout

    at = int(time.time())
    partitions = verified(node, query("-L"), proof, key, at) if "mig" in node else None
    return inventory(node, query("--query-gpu=" + GPU_FIELDS, "--format=csv,noheader,nounits"),
                     query("topo", "-m"), at, partitions)


def _labels(body):
    result = {}
    offset = 0
    while offset < len(body):
        pair = LABEL.match(body, offset)
        check(pair and pair[1] not in result)
        result[pair[1]] = re.sub(r'\\(.)', lambda m:'\n' if m[1] == "n" else m[1], pair[2])
        offset = pair.end()
    return result


def metrics(target, text):
    check(target["kind"] in METRICS and isinstance(target["labels"], dict) and target["labels"])
    prefix, kv, running, queued = METRICS[target["kind"]]
    names = {prefix + ":" + metric: field for metric, field in (
        (kv, "kv_percent"), (running, "running"), (queued, "queued"), ("prompt_tokens_total", "prompt_total"),
        ("generation_tokens_total", "generated_total"))}
    values = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        name = re.split(r"[{\s]", line, maxsplit=1)[0]
        if name not in names:
            continue
        check(len(line) <= 16384)
        match = re.fullmatch(r"[^\s{]+(?:\{(.*)\})?\s+(\S+)\s*", line)
        check(match)
        labels = _labels(match[1] or "")
        if not target["labels"].items() <= labels.items():
            continue
        key = names[name]
        check(key not in values and len(match[2]) <= 48 and VALUE.fullmatch(match[2]))
        value = Decimal(match[2])
        if key == "kv_percent":
            check(value <= 1)
            values[key] = math.ceil(value*100)
        else:
            check(value < 2**53 and value == int(value))
            values[key] = int(value)
    check(len(values) == len(names))
    return values
