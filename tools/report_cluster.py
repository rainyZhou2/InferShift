import argparse
import hashlib
import http.client
import json
import re
import ssl
import sys
from pathlib import Path
from urllib.parse import urlsplit


def unique(pairs):
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("duplicate key")
    return data


def publish(endpoint, credentials, cluster, version, sample):
    uri = urlsplit(endpoint)
    if (uri.scheme != "https" or not uri.hostname or uri.username is not None or
            uri.path not in ("", "/") or uri.query or uri.fragment):
        raise ValueError("invalid API origin")
    if not re.fullmatch("[a-z0-9][a-z0-9-]{0,62}", cluster) or not 1 <= version < 2**53:
        raise ValueError("invalid cluster or generation")
    body = dict(ID=cluster, Version=version, Sample=sample)
    key = hashlib.sha256(json.dumps(body, sort_keys=True, allow_nan=False).encode()).hexdigest()[:40]
    payload = json.dumps(dict(body, RequestID=key), separators=(",", ":"), allow_nan=False).encode()
    if len(payload) > 16384:
        raise ValueError("sample too large")
    tls = ssl.create_default_context(cafile=credentials / "ca.crt")
    tls.minimum_version = ssl.TLSVersion.TLSv1_3
    tls.load_cert_chain(credentials / "tls.crt", credentials / "tls.key")
    token = (credentials / "token").read_text().strip()
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", token):
        raise ValueError("invalid token")
    conn = http.client.HTTPSConnection(uri.hostname, uri.port or 443, timeout=6, context=tls)
    try:
        conn.request("POST", "/v1/telemetry", payload, {
            "Content-Type": "application/json", "Authorization": "Bearer " + token,
            "Idempotency-Key": key, "If-Match": f'"{version}"',
        })
        with conn.getresponse() as response:
            data = json.loads(response.read(16384), object_pairs_hook=unique)
            if response.status != 200:
                return {"status": response.status, "accepted": False}
            if data.get("ID") != cluster or data.get("Version") != version:
                raise ValueError("invalid receipt")
            return dict(data, accepted=True)
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--api", required=True)
    parser.add_argument("--credentials", type=Path, required=True)
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--version", type=int, required=True)
    args = parser.parse_args()
    try:
        raw = sys.stdin.buffer.read(16385)
        if len(raw) > 16384:
            raise ValueError("sample too large")
        sample = json.loads(raw, object_pairs_hook=unique)
        result = publish(args.api, args.credentials, args.cluster, args.version, sample)
    except (OSError, ValueError, AttributeError, http.client.HTTPException):
        result = {"accepted": False, "status": "UNVERIFIED"}
    print(json.dumps(result))
    return 0 if result["accepted"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
