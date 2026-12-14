"""Read a detached etcd range using the layout in internal/store/{pages,volume}.go."""

import base64
import hashlib
import json
import re
import zlib

_MAX_VALUE = 64 << 20
_CHUNK = 448 << 10
_DIGEST = r"[a-f0-9]{64}"
LAYOUT = "etcd-rc7"


def _unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate JSON key")
    return obj


def _nonfinite(_):
    raise ValueError("invalid numeric value")


def loads(raw):
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    return json.loads(raw, object_pairs_hook=_unique, parse_constant=_nonfinite)


def _positive(value):
    if isinstance(value, str) and re.fullmatch("[1-9][0-9]*", value):
        value = int(value)
    if type(value) is not int or not 0 < value < 2**53:
        raise ValueError("invalid etcd counter")
    return value


def revision(blob):
    return _positive(blob["header"]["revision"])


def _bucket(key):
    if key.startswith(("ledger/", "fences/")):
        return f"@page/r{zlib.crc32(key.encode()) % 24:02d}"
    parts = key.split("/", 4)
    if len(parts) == 5 and parts[0] == "managed":
        ingress = "/".join(parts[:4])
        return f"@page/m{zlib.crc32(ingress.encode()) % 8:02d}"
    raise ValueError("unexpected family in storage page")


def _metadata(name, value):
    if name.startswith(("@epoch/", "@eligible/@epoch/")):
        return value == b"true"
    if name == "@blob-gc/import":
        return value == b"done" or re.fullmatch(_DIGEST.encode(), value)
    if re.fullmatch("@blob-gc/pending/" + _DIGEST, name):
        return value == b"1"
    if re.fullmatch("@blob-gc/pin/-?[a-f0-9]+", name):
        return all(re.fullmatch(_DIGEST.encode(), d) for d in value.split(b","))
    return False


def _index(rows):
    chunks, pages, seals = {}, set(), set()
    for name, (value, mod) in rows.items():
        if name.startswith("@blob/"):
            match = re.fullmatch(r"@blob/(" + _DIGEST + r")/([0-9]{4})", name)
            if not match or not 0 < len(value) <= _CHUNK or int(match[2]) * _CHUNK >= _MAX_VALUE:
                raise ValueError("invalid blob chunk")
            chunks.setdefault(match[1], {})[int(match[2])] = (value, mod)
        elif re.fullmatch(r"@page/(r(0[0-9]|1[0-9]|2[0-3])|m0[0-7])", name):
            pages.add(name)
        elif name.startswith("@seal/"):
            seals.add(name.removeprefix("@seal/"))
        elif name.startswith("@") and not _metadata(name, value):
            raise ValueError("unknown or corrupt store metadata")
    if pages != seals:
        raise ValueError("unpaired page or seal")
    return chunks, pages


def _hydrate(row, chunks):
    raw, mod = row
    if raw.startswith(b"\0b1"):
        key = raw[3:].decode("ascii")
        parts = chunks.get(key)
        if not parts or set(parts) != set(range(len(parts))):
            raise ValueError("missing or unordered blob chunks")
        if sum(len(block) for block, _ in parts.values()) > _MAX_VALUE:
            raise ValueError("oversized blob")
        if not mod or any(not 0 < rev < mod for _, rev in parts.values()):
            raise ValueError("unverified blob publication revision")
        raw = b"".join(parts[i][0] for i in range(len(parts)))
        if hashlib.sha256(raw).hexdigest() != key:
            raise ValueError("blob digest mismatch")
    if len(raw) > _MAX_VALUE:
        raise ValueError("oversized stored value")
    if raw.startswith(b"\0z1"):
        stream = zlib.decompressobj()
        try:
            raw = stream.decompress(raw[3:], _MAX_VALUE + 1)
        except zlib.error as exc:
            raise ValueError("damaged compressed value") from exc
        if len(raw) > _MAX_VALUE or not stream.eof or stream.unused_data:
            raise ValueError("oversized, truncated or trailing compressed data")
    if raw.startswith(b"\0"):
        raise ValueError("unsupported storage encoding")
    return raw


def _logical(rows):
    chunks, pages = _index(rows)
    shadowed = set()
    for page in sorted(pages):
        seal = rows["@seal/" + page]
        if not seal[1] or rows[page][1] != seal[1]:
            raise ValueError("missing or inconsistent page revision")
        raw = _hydrate(rows[page], chunks)
        if hashlib.sha256(raw).hexdigest().encode() != _hydrate(seal, chunks):
            raise ValueError("storage page digest mismatch")
        members = loads(raw)
        if not isinstance(members, dict):
            raise ValueError("invalid storage page")
        for name, value in members.items():
            if _bucket(name) != page:
                raise ValueError("misplaced storage page member")
            shadowed.add(name)
            if value is not None:
                yield name, value, seal[1]
    # Only a published pointer makes chunks reachable. A null member hides
    # the old row even when that row appears later in the range response.
    for name, row in rows.items():
        if not name.startswith("@") and name not in shadowed:
            yield name, loads(_hydrate(row, chunks)), row[1]


def records(blob, *, control):
    entries = blob.get("kvs")
    if (blob.get("more", False) is not False or not isinstance(entries, list)
            or _positive(blob["count"]) != len(entries)):
        raise ValueError("empty or incomplete etcd export")
    rev = revision(blob)
    stores = {}
    allowed = {"control"} if control else {"region", "router"}
    for entry in entries:
        name = base64.b64decode(entry["key"], validate=True).decode()
        match = re.fullmatch(r"/infershift/([^/]+)/v1/([^\x00]+)", name)
        if not match or match[1] not in allowed:
            raise ValueError("mixed database export or out-of-scope key")
        rows = stores.setdefault(match[1], {})
        mod = _positive(entry["mod_revision"]) if "mod_revision" in entry else 0
        if match[2] in rows or mod > rev:
            raise ValueError("duplicate or future etcd key")
        rows[match[2]] = (base64.b64decode(entry["value"], validate=True), mod)
    for role, rows in stores.items():
        for name, value, mod in _logical(rows):
            yield role, name, value, mod
