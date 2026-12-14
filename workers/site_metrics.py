"""Normalize vendor metrics and topology at the read-only acquisition boundary."""
import csv
from decimal import Decimal, localcontext
import hashlib
import hmac
import math
import re
import subprocess
import time

from workers.evidence import encode
from workers.site_mig import attach, current_mapping, verified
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
    # Some drivers underline the topology header even when stdout is a pipe.
    lines[0] = re.sub(r"\x1b\[(?:0|4)m", "", " ".join(lines[0])).split()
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


def _mig_unsupported(uid):
    """Require NVML to rule out MIG on this UUID before trusting two N/A flags."""
    import ctypes as c
    try:
        lib = c.CDLL("libnvidia-ml.so.1")
        if lib.nvmlInit_v2() != 0:
            return False
        try:
            handle, current, pending = c.c_void_p(), c.c_uint(), c.c_uint()
            if lib.nvmlDeviceGetHandleByUUID(uid.encode("ascii"), c.byref(handle)) != 0 or not handle.value:
                return False
            # NVML_ERROR_NOT_SUPPORTED. Missing symbols and permission errors are not evidence.
            return lib.nvmlDeviceGetMigMode(handle, c.byref(current), c.byref(pending)) == 3
        finally:
            lib.nvmlShutdown()
    except (OSError, AttributeError):
        return False


def inventory(node, readings, topology, at, partitions=None, *, _live=False):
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
        elif _live and not partitions and mig == pending == "[N/A]":
            check(_mig_unsupported(uid))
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
                     query("topo", "-m"), at, partitions, _live=True)


def _labels(body):
    result = {}
    offset = 0
    while offset < len(body):
        pair = LABEL.match(body, offset)
        check(pair and pair[1] not in result)
        result[pair[1]] = re.sub(r'\\(.)', lambda m:'\n' if m[1] == "n" else m[1], pair[2])
        offset = pair.end()
    return result


def _series(text, names):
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
        yield name, labels, match[2]


def _percent(value):
    check(value <= 1)
    # Keep all 48 possible input digits through scaling before rounding pressure up.
    with localcontext(prec=50):
        return math.ceil(value*100)


def metrics(target, text):
    check(target["kind"] in METRICS and isinstance(target["labels"], dict) and target["labels"])
    prefix, kv, running, queued = METRICS[target["kind"]]
    names = {prefix + ":" + metric: field for metric, field in (
        (kv, "kv_percent"), (running, "running"), (queued, "queued"), ("prompt_tokens_total", "prompt_total"),
        ("generation_tokens_total", "generated_total"))}
    values = {}
    for name, labels, raw in _series(text, names):
        if not target["labels"].items() <= labels.items():
            continue
        key = names[name]
        check(key not in values and len(raw) <= 48 and VALUE.fullmatch(raw))
        value = Decimal(raw)
        if key == "kv_percent":
            values[key] = _percent(value)
        else:
            check(value < 2**53 and value == int(value))
            values[key] = int(value)
    check(len(values) == len(names))
    return values


_DCGM = {
    "DCGM_FI_PROF_GR_ENGINE_ACTIVE": ("legacy", "util"),
    "DCGM_FI_DEV_FB_USED": ("legacy", "used"),
    "DCGM_FI_DEV_FB_FREE": ("legacy", "free"),
    "DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO": ("bytes", "util"),
    "DCGM_FI_DEV_FB_USED_BYTES": ("bytes", "used"),
    "DCGM_FI_DEV_FB_FREE_BYTES": ("bytes", "free"),
}


def _dcgm_samples(raw, slots):
    family = None
    parents = {parent for parent, _ in slots}
    values = {key: {} for key in slots}
    values.update({(p, None): {} for p in parents})
    for name, labels, text in _series(raw.decode(), _DCGM):
        check(("UUID" in labels) != ("uuid" in labels))
        parent = labels.get("UUID", labels.get("uuid"))
        check("GPU_CI_ID" not in labels)
        version, field = _DCGM[name]
        check(version == family or family is None)
        family = version
        check(("GPU_I_ID" in labels) == ("GPU_I_PROFILE" in labels))
        if "GPU_I_ID" in labels:
            key = (parent, labels["GPU_I_ID"])
            check(key in slots and labels["GPU_I_PROFILE"] == slots[key]["MIG"])
        else:
            if parent not in parents or field != "util":
                continue
            key = (parent, None)
        check(field not in values[key] and len(text) <= 48 and VALUE.fullmatch(text))
        value = Decimal(text)
        if field == "util":
            values[key][field] = _percent(value)
        else:
            check(value < 2**53 and value == int(value))
            values[key][field] = int(value)
    check(all("util" in fields for fields in values.values()))
    return values, 1 if family == "legacy" else 1048576


def dcgm_partitions(node, stamp, raw, now, key):
    """Sign one trusted node-local measurement for node --partitions. Times use UTC seconds.

    The independent sampler must bind the oldest sample time, GI mapping and health
    to these exact exporter bytes. A scrape timestamp alone cannot prove freshness.
    """
    check(type(raw) is bytes and 0 < len(raw) <= 4 << 20 and type(key) is bytes and 32 <= len(key) <= 4096)
    check(type(stamp) is dict and stamp.keys() == {"At", "uid", "generation", "metricsSha256", "devices"})
    check(stamp["metricsSha256"] == hashlib.sha256(raw).hexdigest())
    check(type(stamp["devices"]) is list and 0 < len(stamp["devices"]) <= 256)
    slots = {}
    for row in stamp["devices"]:
        check(type(row) is dict and row.keys() == {"UUID", "Parent", "MIG", "instance", "Healthy"})
        check(number(row["instance"]) and type(row["Healthy"]) is bool)
        check(all(type(row[k]) is str for k in ("UUID", "MIG", "Parent")))
        identity = row["Parent"], str(row["instance"])
        check(identity not in slots)
        slots[identity] = row
    current_mapping(node, stamp, now)
    values, unit = _dcgm_samples(raw, slots)
    parents = {p: v["util"] for (p, instance), v in values.items() if instance is None}
    devices = []
    for identity, row in sorted(slots.items()):
        sample = values[identity]
        check(sample.keys() == {"used", "free", "util"})
        # Reserved framebuffer is unavailable to inference.
        memory = (sample["used"] + sample["free"]) // unit
        used = (sample["used"] + unit-1) // unit
        check(0 < memory <= 2**26 and used <= memory)
        devices.append(dict(UUID=row["UUID"], Parent=row["Parent"], MIG=row["MIG"], Healthy=row["Healthy"],
                            Util=sample["util"], MemoryMiB=memory, UsedMiB=used))
    claim = dict(At=stamp["At"], uid=stamp["uid"], generation=stamp["generation"], parents=parents, devices=devices)
    return dict(claim, signature=hmac.digest(key, encode(claim), "sha256").hex())
