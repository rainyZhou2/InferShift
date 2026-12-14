"""Publish one independent node-local DCGM measurement for the site node collector."""
import argparse
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from workers.evidence import encode
from workers.site import publish, read, secret
from workers.site_metrics import dcgm_partitions
from workers.telemetry import check


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("config", "credentials", "metrics", "stamp", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o027)
    path = args.output / "mig.json"
    try:
        node = read(args.config)["node"]
        key = secret(args.credentials, node["uid"] + ".mig")
        stamp = read(args.stamp)
        check(args.metrics.is_file() and not args.metrics.is_symlink())
        with args.metrics.open("rb") as stream:
            raw = stream.read((4 << 20) + 1)
        claim = dcgm_partitions(node, stamp, raw, int(time.time()), key)
        publish(path, encode(claim))
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError, OSError):
        try:
            path.unlink(missing_ok=True)
        except OSError:
            print(encode(dict(status="UNKNOWN", reason="withdrawal-failed")).decode())
            return 2
        print(encode(dict(status="UNKNOWN")).decode())
        return 2
    print(encode(dict(status="OBSERVED", at=claim["At"], devices=len(claim["devices"]))).decode())
    return 0


if __name__ == "__main__":
    sys.exit(main())
