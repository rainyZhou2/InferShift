import argparse
from contextlib import closing
import hashlib
import http.client
import os
import re
import sqlite3
import ssl
import sys
import time
import threading
from pathlib import Path
from urllib.parse import urlsplit

from workers.drain import prepared
from workers.evidence import compile_batch, encode, proof
from workers.sources import normalize
from workers.watermarks import capture
from workers.outbox import Outbox
from workers.reviews import PATH as REVIEW_PATH, reviews
from workers.telemetry import check, load


class Transport:
    direct_attempts = True

    def __init__(self, endpoint, credentials, gateway, resolutions=False):
        self.endpoint = urlsplit(endpoint)
        check(self.endpoint.scheme == "https" and self.endpoint.hostname and not self.endpoint.username
              and endpoint == "https://" + self.endpoint.netloc)
        self.directory = credentials
        self.gateway = gateway
        check(not (gateway and resolutions))
        self.resolutions = resolutions

    def __call__(self, path, body=None, revision=None):
        check(path.startswith("/internal/") if self.gateway else path.startswith("/v1/"))
        if self.resolutions:
            check(path.split("?")[0] == REVIEW_PATH)
        folder = self.directory
        context = ssl.create_default_context(cafile=folder / "ca.crt")
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(folder / "tls.crt", folder / "tls.key")
        headers = {"Content-Type": "application/json"}
        if not self.gateway and not self.resolutions:
            token = (folder / "token").read_text().strip()
            check(re.fullmatch(r"[A-Za-z0-9_.-]+", token))
            headers["Authorization"] = "Bearer " + token
            if body is not None:
                headers["Idempotency-Key"] = body.get("RequestID") or body["requestId"]
            if revision is not None:
                headers["If-Match"] = f'"{revision}"'
        conn = http.client.HTTPSConnection(self.endpoint.hostname, self.endpoint.port, context=context, timeout=4)
        try:
            conn.request("GET" if body is None else "POST", path, encode(body) if body is not None else None, headers)
            with conn.getresponse() as response:
                check(response.status == 200 if self.resolutions else response.status in (200, 201, 202, 204))
                if response.status == 204:
                    return {}
                data = response.read(1048577)
                check(len(data) <= 1048576)
                return load(data)
        except http.client.HTTPException as exc:
            raise OSError("response-unconfirmed") from exc
        finally:
            conn.close()


def scan(inbox, outbox, key, client):
    failed = 0
    try:
        files = sorted(p for p in inbox.iterdir() if p.name.endswith(".json"))
    except OSError:
        outbox.mark("scan", False)
        return 1
    legacy = {name for name, in outbox.db.execute("SELECT name FROM legacy")}
    if legacy:
        files.sort(key=lambda p: p.name not in legacy)
    for file in files:
        file_id = hashlib.sha256(os.fsencode(file.name)).hexdigest()
        digest = ""
        try:
            check(not file.is_symlink() and file.is_file() and file.stat().st_size <= 32000000)
            with file.open("rb") as source:
                data = source.read(32000001)
            check(len(data) <= 32000000)
            digest = hashlib.sha256(data).hexdigest()
            if outbox.known(file.name, digest):
                if file.name in legacy:
                    outbox.backfill(file.name, normalize(load(data)), key)
                continue
            raw = load(data)
            value = normalize(raw)
            operator = getattr(client, "resolutions", False)
            check((client.gateway or operator) == (value["kind"] == "drain"))
            if value["kind"] == "events" and legacy:
                check(not outbox.pending_upgrade())
            if operator:
                tasks = list(reviews(raw, value, key, client))
            elif client.gateway:
                tasks = [("@drain", *prepared(value, proof(key, value)))]
            else:
                tasks = list(compile_batch(value, key, client))
            if value["kind"] == "events" and "usage" in value["outputs"] and not any(path.endswith("/usage") for path, *_ in tasks):
                outbox.reject(file_id, digest, "unallocated-usage")
                failed += 1
                if not tasks:
                    continue
            check(tasks)
            outbox.enqueue(file.name, digest, tasks, capture(value, key, tasks))
        except (KeyError, IndexError, TypeError, ValueError, OSError, OverflowError, RecursionError) as exc:
            failed += 1
            outbox.reject(file_id, digest, type(exc).__name__)
            print("evidence-rejected", file_id[:16], type(exc).__name__, file=sys.stderr, flush=True)
    failed += outbox.pending_upgrade()
    outbox.mark("scan", not failed)
    return failed


def cycle(inbox, outbox, key, client):
    outbox.flush(client, int(time.time()))
    failed = scan(inbox, outbox, key, client)
    outbox.flush(client, int(time.time()))
    backlog = dict(outbox.db.execute("SELECT state,count(*) FROM spool GROUP BY state"))
    if failed or backlog.get("dead") or backlog.get("pending"):
        print("bridge-backlog", backlog, "rejected", failed, file=sys.stderr, flush=True)
        return 1
    return 0


def sender(path, transport, stopped):
    out = None
    try:
        out = Outbox(path)
        while not stopped.is_set():
            out.flush(transport, int(time.time()))
            stopped.wait(.5)
    finally:
        stopped.set()
        if out is not None:
            out.db.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint")
    commands = parser.add_mutually_exclusive_group()
    commands.add_argument("--status", action="store_true")
    commands.add_argument("--archive", action="store_true")
    commands.add_argument("--probe", choices=("live", "ready"))
    roles = parser.add_mutually_exclusive_group()
    roles.add_argument("--gateway", action="store_true")
    roles.add_argument("--resolutions", action="store_true")
    parser.add_argument("--credentials", type=Path)
    parser.add_argument("--inbox", type=Path)
    parser.add_argument("--db", required=True)
    parser.add_argument("--once", action="store_true")
    commands.add_argument("--retry")
    args = parser.parse_args()
    os.umask(0o077)
    if (args.probe or args.status or args.archive or args.retry) and not Path(args.db).is_file():
        return 1
    outbox = Outbox(args.db)
    with closing(outbox.db):
        return run(args, outbox, parser)


def run(args, outbox, parser):
    if args.probe:
        return int(not outbox.healthy(args.probe == "ready"))
    if args.status or args.archive:
        print(encode(outbox.status() if args.status else dict(compacted=outbox.archive())).decode())
        return 0
    if args.retry and not args.endpoint:
        outbox.retry(args.retry)
        print(encode(dict(queued=args.retry)).decode())
        return 0
    if not args.endpoint or not args.credentials or not args.inbox:
        parser.error("--endpoint, --credentials and --inbox required")
    transport = Transport(args.endpoint, args.credentials, args.gateway, args.resolutions)
    identity = hashlib.sha256(encode([args.endpoint, "resolutions" if args.resolutions else args.gateway])).hexdigest()
    outbox.enqueue("@destination", identity, [])
    if args.retry:
        outbox.retry(args.retry)
    key = (args.credentials / "evidence.key").read_bytes()
    check(len(key) >= 32 and args.inbox.is_dir())
    if args.once:
        return cycle(args.inbox, outbox, key, transport)
    with outbox.db:
        outbox.db.execute("DELETE FROM health")
    stopped = threading.Event()
    thread = threading.Thread(target=sender, args=(args.db, transport, stopped), daemon=True)
    thread.start()
    try:
        while not stopped.is_set():
            scan(args.inbox, outbox, key, transport)
            stopped.wait(1)
        return 1
    finally:
        stopped.set()
        thread.join(5)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (sqlite3.Error, ValueError, OSError) as exc:
        sys.exit("bridge-unavailable " + type(exc).__name__)
