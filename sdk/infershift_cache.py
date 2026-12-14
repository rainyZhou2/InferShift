"""Site-local, read-only prefix replay. Inputs contain keyed block identities, never token IDs."""
from dataclasses import dataclass
import hmac
import re


def _require(ok):
    if not ok:
        raise ValueError("invalid-cache-evidence")


def _integer(value, low=0, high=2**53-1):
    _require(type(value) is int and low <= value <= high)
    return value


def _digest(value):
    _require(type(value) is str and re.fullmatch("[0-9a-f]{64}", value))
    return value


def _fields(row, *keys):
    _require(type(row) is dict and row.keys() == set(keys))


class PrefixEncoder:
    """Use one private key per sharing domain and epoch. Arguments are SHA-256 hex digests."""
    def __init__(self, key, epoch, *, model, tokenizer, template, adapter, position, layout, sharing):
        _require(type(key) is bytes and 32 <= len(key) <= 4096)
        fields = (model, tokenizer, template, adapter, position, layout, sharing)
        context = b"infershift/cache/v1" + _integer(epoch, 1).to_bytes(8)
        context += b"".join(bytes.fromhex(_digest(value)) for value in fields)
        self._secret = hmac.digest(key, context, "sha256")
        self.binding = hmac.digest(self._secret, b"binding", "sha256").hex()

    def block(self, digest, tokens, parent=""):
        """Bind the engine's block digest to its length and previous keyed block."""
        raw = bytes.fromhex(_digest(digest)) + _integer(tokens, 1, 1000000).to_bytes(4)
        if parent != "":
            raw += bytes.fromhex(_digest(parent))
        return hmac.digest(self._secret, b"block" + raw, "sha256").hex()


@dataclass(frozen=True)
class _Block:
    seq: int
    stored_ms: int
    parent: str
    tokens: int
    until_ms: int
    wire_bytes: int
    memory_bytes: int


def _readback(replica, at):
    _fields(replica, "slot", "generation", "binding", "keyEpoch", "watermarkMs", "lastSeq", "events")
    _digest(replica["binding"])
    _integer(replica["keyEpoch"], 1)
    _integer(replica["watermarkMs"], at)
    events = replica["events"]
    _require(type(events) is list and len(events) == _integer(replica["lastSeq"], 1, 65536))
    index = {}
    generation, last = 0, 1
    common = ("seq", "generation", "atMs", "event")
    for seq, row in enumerate(events, 1):
        _require(type(row) is dict and row.keys() >= set(common))
        _require(_integer(row["seq"], 1) == seq)
        last = _integer(row["atMs"], last, at)
        current = _integer(row["generation"], 1)
        if row["event"] == "RESET":
            _fields(row, *common)
            _require(current > generation)
            generation = current
            index.clear()
            continue
        _require(current == generation)
        block = _digest(row.get("block"))
        if row["event"] == "EVICT":
            _fields(row, *common, "block")
            _require(block in index)
            del index[block]
            continue
        _require(row["event"] == "STORE" and row.get("tier") in ("HBM", "EXTERNAL"))
        remote = row["tier"] == "EXTERNAL"
        costs = ("wireBytes", "memoryBytes") if remote else ()
        _fields(row, *common, "block", "parent", "tokens", "untilMs", "tier", *costs)
        _require(block not in index and block != row["parent"])
        if row["parent"] != "":
            _digest(row["parent"])
        index[block] = _Block(seq, last, row["parent"], _integer(row["tokens"], 1, 1000000),
                              _integer(row["untilMs"], last+1),
                              _integer(row["wireBytes"], 1) if remote else 0,
                              _integer(row["memoryBytes"], 1) if remote else 0)
    _require(generation == _integer(replica["generation"], 1))
    return index


@dataclass(frozen=True)
class _Transfer:
    wireBytesPerSecond: int
    queueMs: int
    rttMs: int
    budgetBytes: int
    memoryBytes: int


def _milliseconds(units, per_second):
    return _integer((1000*units + per_second-1)//per_second)


def _prefix(chain, index, at, ceiling):
    matches, total, parent = [], 0, ""
    for key, tokens in chain.items():
        block = index.get(key)
        if not block:
            return matches, "MISSING"
        # A replacement ancestor has a newer sequence than its stale descendants.
        if (matches and block.seq <= matches[-1].seq) or block.parent != parent or block.tokens != tokens:
            return matches, "LINEAGE"
        if block.until_ms <= at:
            return matches, "EXPIRED"
        if total + tokens > ceiling:
            return matches, "CEILING"
        matches.append(block)
        total += tokens
        parent = key
    return matches, "END"


def _project(blocks, at, expiry, remaining, speed, transfer):
    if not blocks:
        return None, "NO_EXTERNAL"
    if not transfer:
        return None, "DISABLED"
    wire = memory = external = 0
    baseline = _milliseconds(remaining, speed)
    best = None
    status = "NO_SAVING"
    for block in blocks:
        expiry = min(expiry, block.until_ms)
        remaining -= block.tokens
        if block.wire_bytes:
            external += block.tokens
            wire += block.wire_bytes
            memory += block.memory_bytes
        if wire > transfer.budgetBytes:
            status = "WIRE"
            break
        if memory > transfer.memoryBytes:
            status = "MEMORY"
            break
        ms = transfer.queueMs + transfer.rttMs + _milliseconds(wire, transfer.wireBytesPerSecond)
        if at + ms >= expiry:
            status = "EXPIRES"
            break
        cost = ms + _milliseconds(remaining, speed)
        saved = baseline - cost
        if saved > 0 and (best is None or saved > best["savedMs"]):
            best = dict(externalTokens=external, wireBytes=wire, memoryBytes=memory,
                        transferMs=ms, recomputeTokens=remaining, totalMs=cost, savedMs=saved)
    return best, "PROJECTED" if best else status


def _estimate(matches, stop, at, inputs, speed, transfer):
    split = next((i for i, b in enumerate(matches) if b.wire_bytes), len(matches))
    local = matches[:split]
    remaining = inputs - sum(b.tokens for b in local)
    expiry = min((b.until_ms for b in local), default=None)
    best, status = _project(matches[split:], at, expiry or 2**53, remaining, speed, transfer)
    if best:
        best["reuseTokens"] = inputs - best["recomputeTokens"]
    return dict(localTokens=inputs-remaining, recomputeTokens=remaining,
                recomputeMs=_milliseconds(remaining, speed), projection=best,
                localAgeMs=at-local[0].stored_ms if local else None, localUntilMs=expiry,
                localStop="EXTERNAL" if len(matches) > split else stop, transferStatus=status)


def replay(data):
    """Replay one bounded observation at a caller-supplied UTC millisecond cut. Invalid data raises ValueError."""
    _require(type(data) is dict and data.get("kind") == "cache.replay.v1")
    transfer = None
    if "transfer" in data:
        fields = data["transfer"]
        _fields(fields, "wireBytesPerSecond", "queueMs", "rttMs", "budgetBytes", "memoryBytes")
        transfer = _Transfer(**{k: _integer(v, int(k == "wireBytesPerSecond")) for k, v in fields.items()})
    _fields(data, "kind", "atMs", "binding", "keyEpoch", "inputTokens", "maxReuseTokens",
            "chain", "prefillTokensPerSecond", "replicas", *(("transfer",) if transfer else ()))
    binding, epoch = _digest(data["binding"]), _integer(data["keyEpoch"], 1)
    at = _integer(data["atMs"], 1)
    inputs = _integer(data["inputTokens"], 1, 1000000)
    ceiling = _integer(data["maxReuseTokens"], 0, inputs-1)
    speed = _integer(data["prefillTokensPerSecond"], 1)
    chain = {}
    _require(type(data["chain"]) is list and len(data["chain"]) <= 4096)
    for row in data["chain"]:
        _fields(row, "block", "tokens")
        key = _digest(row["block"])
        _require(key not in chain)
        chain[key] = _integer(row["tokens"], 1, inputs)
    _require(sum(chain.values()) <= inputs)
    replicas = data["replicas"]
    _require(type(replicas) is list and 1 <= len(replicas) <= 256)
    rows = {}
    count = 0
    for replica in replicas:
        _require(type(replica) is dict and type(replica.get("events")) is list)
        count += len(replica["events"])
        _require(count <= 65536)
        index = _readback(replica, at)
        slot = _integer(replica["slot"])
        _require(slot not in rows)
        if replica["keyEpoch"] != epoch:
            matches, stop = [], "KEY_EPOCH"
        elif replica["binding"] != binding:
            matches, stop = [], "BINDING"
        else:
            matches, stop = _prefix(chain, index, at, ceiling)
        rows[slot] = dict(slot=slot, **_estimate(matches, stop, at, inputs, speed, transfer))
    return dict(status="REPLAY_ONLY", replicas=[rows[k] for k in sorted(rows)])


def main():
    """Run an offline observation. Inputs and prefix handles never appear in diagnostics."""
    import argparse
    import json
    from pathlib import Path

    def unique(pairs):
        value = dict(pairs)
        _require(len(value) == len(pairs))
        return value

    parser = argparse.ArgumentParser(description="Replay a site-local cache observation")
    parser.add_argument("input", type=Path)
    args = parser.parse_args()
    try:
        _require(args.input.is_file() and not args.input.is_symlink())
        with args.input.open("rb") as f:
            data = f.read((32 << 20) + 1)
        _require(len(data) <= 32 << 20)
        report = replay(json.loads(data, object_pairs_hook=unique))
    except (OSError, ValueError, RecursionError):
        print(json.dumps(dict(status="UNKNOWN")))
        return 1
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
