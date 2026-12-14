"""Exercise export DDL, JSONEachRow and logical deduplication on an isolated cached image."""
import base64
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from workers.export import activity
from workers.export_targets import insert_path
from workers.evidence import encode


def main():
    record = dict(Trace="1"*32, Span="2"*32, Actor="test", RequestID="one", Role="sre",
                  Method="POST", Path="/v1/test", At=1, Status=0, DurationMS=0)
    config = dict(tenant="team", scope="test")
    rows = [activity(config, bytes(32), dict(record, Status=status)) for status in (0, 201)]
    raw = b"".join(encode(r) + b"\n" for r in rows)
    path = insert_path("analytics.infershift", raw)
    ddl = (ROOT / "examples/site/exports.sql").read_bytes()
    script = f"""
set -eu
clickhouse server --config-file /etc/clickhouse-server/config.xml --daemon
for n in $(seq 1 100); do
  if wget --quiet -O /dev/null http://127.0.0.1:8123/ping; then break; fi
  sleep .1
done
echo '{base64.b64encode(ddl).decode()}' | base64 -d | clickhouse client --multiquery
echo '{base64.b64encode(raw).decode()}' | base64 -d > /tmp/rows
for attempt in 1 2; do
  wget -nv --post-file=/tmp/rows -O - 'http://127.0.0.1:8123{path}'
done
clickhouse client --query "SELECT count(),max(version),max(JSONExtractUInt(payload,'Status')) FROM analytics.infershift FINAL"
"""
    proc = subprocess.run(["docker", "run", "--rm", "--pull=never", "-i", "--network", "none", "--memory", "2g",
                           "--cpus", "2", "--user", "clickhouse", "--entrypoint", "/bin/bash",
                           "clickhouse/clickhouse-server:24.8", "-s"], input=script, text=True,
                          stdout=subprocess.PIPE, timeout=45, check=True)
    if proc.stdout.strip() != "1\t2\t201":
        raise ValueError("unexpected-deduplication-result")
    print("ClickHouse 24.8 verified 1 terminal version after duplicate HTTP inserts")


if __name__ == "__main__":
    main()
