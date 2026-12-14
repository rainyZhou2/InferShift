"""Run approved isolated benchmarks or prepare independent Insights measurements."""
import argparse
import os
from pathlib import Path
import sys

from workers.evidence import encode
from workers.site import read, publish
from workers.site_calibration import combine, live, validate
from workers.site_transport import origin


def main():
    parser = argparse.ArgumentParser()
    modes = parser.add_subparsers(dest="mode", required=True)
    for mode in ("live", "combine"):
        sub = modes.add_parser(mode)
        sub.add_argument("--output", type=Path, required=True)
        if mode == "live":
            sub.add_argument("--confirm-isolated", action="store_true", required=True)
            sub.add_argument("--config", type=Path, required=True)
            sub.add_argument("--endpoint", required=True)
            sub.add_argument("--credentials", type=Path, required=True)
        if mode == "combine":
            sub.add_argument("reports", type=Path, nargs="+")
    args = parser.parse_args()
    os.umask(0o077)
    try:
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
        else:
            if sum(p.stat().st_size for p in args.reports) > 128000000:
                raise ValueError()
            result = combine([read(p, 8000000) for p in args.reports])
        publish(args.output, encode(result) + b"\n", immutable=True)
        print(encode(dict(status=result.get("status", "PREPARED"), origin=result.get("origin", "ISOLATED"),
                          reports=len(result.get("Measurements", [])))).decode())
        return 2 if result.get("status") == "UNKNOWN" else 0
    except (ValueError, KeyError, TypeError, OSError, OverflowError, AttributeError, RecursionError) as exc:
        print(encode(dict(status="UNKNOWN", reason=type(exc).__name__)).decode())
        return 2


if __name__ == "__main__":
    sys.exit(main())
