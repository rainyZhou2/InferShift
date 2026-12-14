"""Preview a signed provider statement against one project. Pass --apply to record missing lines."""
import argparse
from hashlib import sha256
import http.client
import json
from pathlib import Path
import re
import ssl
import subprocess
import time
from urllib.parse import urlsplit

if __package__:
    from .verify_invoice import MAX, compare, read, signed_statement
else:
    from verify_invoice import MAX, compare, read, signed_statement


FAILURES = (OSError, http.client.HTTPException, KeyError, TypeError, ValueError,
            RecursionError, subprocess.TimeoutExpired)


class Ledger:
    def __init__(self, api, credentials):
        uri = urlsplit(api)
        if (uri.scheme != "https" or not uri.hostname or uri.username is not None
                or uri.path not in ("", "/") or uri.query or uri.fragment or uri.port == 0):
            raise ValueError("expected one HTTPS origin")
        tls = ssl.create_default_context(cafile=credentials / "ca.crt")
        tls.minimum_version = ssl.TLSVersion.TLSv1_3
        tls.load_cert_chain(credentials / "tls.crt", credentials / "tls.key")
        self.token = read(credentials / "token", 16384).decode("ascii").strip()
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", self.token):
            raise ValueError("invalid operator token")
        self.connection = http.client.HTTPSConnection(uri.hostname, uri.port or 443, context=tls, timeout=8)

    def request(self, row=None):
        headers = {"Authorization": "Bearer " + self.token}
        if row is None:
            method, path, body, limit = "GET", "budget", None, 8 << 20
        else:
            method, path, body, limit = "POST", "invoices", json.dumps(row).encode(), 128
            headers.update({"Content-Type": "application/json", "Idempotency-Key": row["RequestID"],
                            "If-Match": f'"{row["Version"]}"'})
        try:
            self.connection.request(method, "/v1/insights/" + path, body, headers)
            with self.connection.getresponse() as response:
                raw = response.read(limit + 1)
                if response.status != 200 or not raw or len(raw) > limit or response.length:
                    raise ValueError("unconfirmed ledger response")
                return raw
        except (OSError, http.client.HTTPException, ValueError):
            self.connection.close()
            raise


def reconcile(statement, ledger, apply):
    before = compare(statement, ledger.request())
    if before["state"] == "MATCH":
        return before
    if before["changed"] or before["unexpected"]:
        return dict(before, state="CONFLICT")
    version = before["version"]
    if version + len(before["missing"]) > MAX:
        raise ValueError("ledger version overflow")
    if not apply:
        return dict(before, state="READY")

    lines = {line["ID"]: line for line in statement.provider["Invoices"]}
    deadline = time.monotonic() + 120
    stopped = None
    for key in before["missing"]:
        identity = f"{statement.digest}/{key}/{version}".encode()
        request_id = sha256(identity).hexdigest()[:40]
        if time.monotonic() >= deadline:
            stopped = key
            break
        try:
            receipt = json.loads(ledger.request(dict(lines[key], RequestID=request_id, Version=version)))
            if type(receipt) is not int or receipt != version + 1:
                raise ValueError("unexpected ledger version")
            version = receipt
        except FAILURES:
            stopped = key
            break

    # A lost response can follow a committed line. Only a new export can establish coverage.
    try:
        after = compare(statement, ledger.request())
        if after["version"] < version:
            raise ValueError("ledger is older than a confirmed write")
    except FAILURES:
        return dict(state="UNCONFIRMED", initial=before, stoppedAt=stopped, lastAcknowledgedVersion=version)
    if after["changed"] or after["unexpected"]:
        after["state"] = "CONFLICT"
    elif after["missing"]:
        after["state"] = "PARTIAL"
    return dict(after, initialVersion=before["version"], stoppedAt=stopped, lastAcknowledgedVersion=version)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("statement", "signature", "public_key"):
        parser.add_argument(field, type=Path)
    parser.add_argument("--api", required=True)
    parser.add_argument("--credentials", type=Path, required=True)
    parser.add_argument("--apply", action="store_true", help="submit missing lines with version checks")
    args = parser.parse_args()
    try:
        statement = signed_statement(args.statement, args.signature, args.public_key)
        ledger = Ledger(args.api, args.credentials)
        try:
            result = reconcile(statement, ledger, args.apply)
        finally:
            ledger.connection.close()
    except FAILURES:
        result = {"state": "UNVERIFIED"}
    print(json.dumps(result, sort_keys=True))
    if result["state"] == "UNVERIFIED":
        return 1
    return 0 if result["state"] in ("READY", "MATCH") else 2


if __name__ == "__main__":
    raise SystemExit(main())
