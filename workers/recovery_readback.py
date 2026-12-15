"""Capture authenticated zero-grant or router readback with separate mTLS identities."""
import argparse
import os
from pathlib import Path
import sys

from workers.bridge import Transport
from workers.evidence import DIGEST, encode
from workers.reviews import attempts, pending_rows
from workers.site import publish, read
from workers.telemetry import ID, check, number


def validate(value):
    route, active, ids = value["Route"].split("/"), value["Active"], value["Tickets"]
    check(len(route) == 3 and all(ID.fullmatch(x) for x in route))
    check(number(value["Since"]) and value["Since"] > 0)
    check(DIGEST.fullmatch(value["Plan"]) and ID.fullmatch(value["GrantID"]))
    check(number(active) and 0 < active <= 4096 and type(ids) is list)
    check(len(set(ids)) == len(ids) == min(active, 48) and all(ID.fullmatch(i) for i in ids))
    return route


def read_pending(route, fetch):
    parts = route.split("/")
    check(len(parts) == 3 and all(ID.fullmatch(x) for x in parts))
    value = fetch("/internal/pending", {"Route": route})
    check(validate(value) == parts)
    return value


def read_holds(pending, fetch):
    validate(pending)
    ids, active = pending["Tickets"], pending["Active"]
    rows = attempts(ids, fetch) if active <= 48 else pending_rows(fetch)
    return matching_holds(pending, rows)


def matching_holds(pending, rows):
    _, pool, traffic = validate(pending)
    ids, active = pending["Tickets"], pending["Active"]
    holds = {}
    for row in rows:
        if (row["Pool"], row["Class"], row["Plan"]) != (pool, traffic, pending["Plan"]):
            continue
        rid = row["RequestID"]
        check(ID.fullmatch(rid) and rid not in holds and row["State"] == "HOLD" and len(holds) < active)
        holds[rid] = row
    check(len(holds) == active and sorted(holds)[:48] == sorted(ids))
    return [holds[i] for i in sorted(holds)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    role = parser.add_mutually_exclusive_group(required=True)
    role.add_argument("--route", help="read /internal/pending as gateway reconciler")
    role.add_argument("--pending", type=Path, help="read matching attempts as regional operator")
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--credentials", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    options = parser.parse_args()
    os.umask(0o077)
    gateway = options.route is not None
    client = Transport(options.endpoint, options.credentials, gateway, not gateway)
    result = read_pending(options.route, client) if gateway else read_holds(read(options.pending), client)
    publish(options.out, encode(result), immutable=True)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, TypeError, KeyError, RecursionError, AttributeError) as exc:
        sys.exit("recovery-readback-unconfirmed manual-review " + type(exc).__name__)
