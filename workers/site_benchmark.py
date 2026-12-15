"""Run approved isolated benchmarks or prepare independent Insights measurements."""
import argparse
import os
from pathlib import Path
import sqlite3
import sys

from workers.benchmark_monitor import collect
from workers.evidence import encode
from workers.profiles import evaluate, lookup
from workers.site import read, publish
from workers.site_calibration import combine, live, validate
from workers.site_transport import origin


def main():
    parser = argparse.ArgumentParser()
    modes = parser.add_subparsers(dest="mode", required=True)
    for mode in ("live", "combine", "profile", "lookup", "monitor"):
        sub = modes.add_parser(mode)
        sub.add_argument("--output", type=Path, required=True)
        if mode == "live":
            sub.add_argument("--confirm-isolated", action="store_true", required=True)
            sub.add_argument("--config", type=Path, required=True)
            sub.add_argument("--endpoint", required=True)
            sub.add_argument("--credentials", type=Path, required=True)
        if mode in ("profile", "lookup", "monitor"):
            sub.add_argument("--catalog", type=Path, required=True)
            sub.add_argument("--as-of", type=int, required=mode != "monitor", help="evaluation time in Unix seconds")
        if mode == "monitor":
            sub.add_argument("--state", type=Path, required=True)
            sub.add_argument("--verify-from", type=int, required=True, help="start of independent validation in Unix seconds")
            sub.add_argument("--inbox", type=Path)
            sub.add_argument("--interval-sec", type=int, help="watch the inbox until interrupted")
            sub.add_argument("reports", type=Path, nargs="*")
        if mode == "lookup":
            sub.add_argument("--report", type=Path, required=True)
            sub.add_argument("--digest", required=True, help="previously pinned profile report digest")
            sub.add_argument("--config", type=Path, required=True)
        if mode in ("combine", "profile"):
            sub.add_argument("reports", type=Path, nargs="+")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        if args.mode == "monitor":
            return collect(args)
        if args.mode == "live":
            run = read(args.config)
            validate(run)
            origin(args.endpoint)
            if args.output.exists():
                raise FileExistsError()
            # An interrupted incident is not automatically replayable.
            marker = args.output.parent / (run["incident"] + ".started")
            marker.touch(exist_ok=False, mode=0o600)
            result = live(run, args.endpoint, args.credentials)
        elif args.mode == "lookup":
            result = lookup(read(args.catalog), read(args.report, 8000000), args.digest,
                            validate(read(args.config)), args.as_of)
        else:
            if len(args.reports) > 1024 or sum(p.stat().st_size for p in args.reports) > 128000000:
                raise ValueError()
            reports = [read(p, 8000000) for p in args.reports]
            if args.mode == "profile":
                result = evaluate(read(args.catalog), reports, args.as_of)
            else:
                result = combine(reports)
        publish(args.output, encode(result) + b"\n", immutable=True)
        if args.mode in ("profile", "lookup"):
            print(encode({k: result[k] for k in ("status", "reason", "digest") if k in result}).decode())
        else:
            print(encode(dict(status=result.get("status", "PREPARED"), origin=result.get("origin", "ISOLATED"),
                              reports=len(result.get("Measurements", [])))).decode())
        return 2 if result.get("status") == "UNKNOWN" else 0
    except (ValueError, KeyError, TypeError, OSError, OverflowError, AttributeError, RecursionError, sqlite3.Error) as exc:
        print(encode(dict(status="UNKNOWN", reason=type(exc).__name__)).decode())
        return 2


if __name__ == "__main__":
    sys.exit(main())
