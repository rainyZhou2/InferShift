"""Compare exported invoice lines against a provider's signed micro-CNY statement."""
import argparse
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile


MAX = 9007199254740991
ID = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")


def read(path, limit=8 << 20):
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if not 0 < len(raw) <= limit:
        raise ValueError("empty or oversized evidence")
    return raw


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate field")
    return obj


def check_signature(raw, sig, key):
    # Verify the same bytes we later parse, including whitespace.
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        for name, data in (("statement", raw), ("signature", sig), ("issuer", key)):
            (root / name).write_bytes(data)

        def openssl(*args):
            result = subprocess.run(["openssl", *args], cwd=root, capture_output=True,
                                    stdin=subprocess.DEVNULL, timeout=10)
            if result.returncode:
                raise ValueError("unverified provider statement or key")
            return result.stdout

        public = openssl("pkey", "-pubin", "-in", "issuer", "-outform", "DER")
        if not public.startswith(bytes.fromhex("302a300506032b6570032100")) or len(public) != 44 or len(sig) != 64:
            raise ValueError("expected Ed25519 signature and public key")
        openssl("pkeyutl", "-verify", "-rawin", "-pubin", "-inkey", "issuer",
                "-in", "statement", "-sigfile", "signature")
        return sha256(public).hexdigest()


def lines(obj, provider=False):
    if not isinstance(obj, dict) or not ID.fullmatch(obj["Tenant"]) or not ID.fullmatch(obj["Scope"]):
        raise ValueError("invalid project")
    end, rows = obj["ThroughDay"], obj["Invoices"]
    if type(end) is not int or not 30 <= end <= MAX or type(obj["Days"]) is not int or obj["Days"] != 30:
        raise ValueError("invalid UTC period")
    if rows is None and not provider:
        rows = []
    if not isinstance(rows, list) or len(rows) > 8192 or (provider and not rows):
        raise ValueError("invalid statement size")
    out, total = {}, 0
    for row in rows:
        amounts = (row["ComputeMicros"], row["NetworkMicros"], row["StorageMicros"])
        key, day, cluster = row["ID"], row["Day"], row["Cluster"]
        if (key in out or not ID.fullmatch(key) or not ID.fullmatch(cluster)
                or type(day) is not int or not end-30 < day <= end
                or any(type(v) is not int or not 0 <= v <= MAX//3 for v in amounts)
                or sum(amounts) == 0):
            raise ValueError("duplicate, invalid or out-of-period line")
        if provider and set(row) != {"ID", "Cluster", "Day", "ComputeMicros", "NetworkMicros", "StorageMicros"}:
            raise ValueError("unknown provider charge field")
        total += sum(amounts)
        if total > MAX:
            raise ValueError("total exceeds ledger capacity")
        out[key] = (cluster, day, *amounts)
    return out, total


@dataclass(frozen=True)
class Statement:
    provider: dict
    expected: dict
    total: int
    digest: str
    fingerprint: str


def signed_statement(statement, signature, public_key):
    raw = read(statement)
    fingerprint = check_signature(raw, read(signature, 64), read(public_key, 4096))
    provider = json.loads(raw, object_pairs_hook=unique)
    expected, total = lines(provider, True)
    if (provider["Format"] != "InferShift/Invoice/v1" or provider["Currency"] != "CNY"
            or set(provider) != {"Format", "Currency", "Tenant", "Scope", "ThroughDay", "Days", "Invoices"}):
        raise ValueError("invalid provider statement format")
    return Statement(provider, expected, total, sha256(raw).hexdigest(), fingerprint)


def compare(statement, report):
    local = json.loads(report, object_pairs_hook=unique)
    actual, recorded = lines(local)
    expected = statement.expected
    if (any(local[k] != statement.provider[k] for k in ("Tenant", "Scope", "ThroughDay", "Days"))
            or type(local["Version"]) is not int or not 0 <= local["Version"] <= MAX):
        raise ValueError("inconsistent project, version, period or format")
    return dict(state="MATCH" if expected == actual else "DIFFERENT", tenant=local["Tenant"],
                scope=local["Scope"], throughDay=local["ThroughDay"], version=local["Version"],
                providerSHA256=statement.digest, reportSHA256=sha256(report).hexdigest(),
                publicKeySHA256=statement.fingerprint, totalMicros=statement.total, recordedMicros=recorded,
                missing=sorted(expected.keys() - actual.keys()), unexpected=sorted(actual.keys() - expected.keys()),
                changed=sorted(k for k in expected.keys() & actual.keys() if expected[k] != actual[k]))


def verify(export, statement, signature, public_key):
    return compare(signed_statement(statement, signature, public_key), read(export))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("export", "statement", "signature", "public_key"):
        parser.add_argument(field, type=Path)
    args = parser.parse_args()
    try:
        result = verify(**vars(args))
    except (OSError, KeyError, TypeError, ValueError, RecursionError, subprocess.TimeoutExpired) as err:
        print(f"Unverified: {err}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0 if result["state"] == "MATCH" else 2


if __name__ == "__main__":
    sys.exit(main())
