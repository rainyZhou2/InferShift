"""Isolated benchmark CLI. The fixture never opens a socket."""
import argparse
import io
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from workers.evidence import encode
from workers.site import read, publish
from workers.site_calibration import measure, report, validate
from workers.site_benchmark import main


def fixture():
    run = read(ROOT / "examples/site/benchmark.json")
    p = validate(run)
    chunks = []
    for i in range(p["outputTokens"]):
        choice = dict(index=0, logprobs={"tokens": ["x"]}, text="x",
                      finish_reason="length" if i == p["outputTokens"]-1 else None)
        chunks.append(dict(id="local", model=p["model"], choices=[choice]))
    chunks.append(dict(id="local", model=p["model"], choices=[],
                       usage=dict(prompt_tokens=p["inputTokens"], completion_tokens=p["outputTokens"])))
    data = b"".join(b"data: " + encode(row) + b"\n\n" for row in chunks) + b"data: [DONE]\n\n"
    points = []
    for rate in p["steps"]:
        requests = []
        for _ in range(rate*p["seconds"]):
            clock = iter(range(rate*90000, 2000000, 20000))
            requests.append(measure(io.BytesIO(data), p, lambda:next(clock)))
        points.append(requests)
    return report(run, 1700000000, 1700000006, points, "CPU_FIXTURE")


if __name__ == "__main__":
    if sys.argv[1:2] != ["fixture"]:
        sys.exit(main())
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["fixture"])
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    result = fixture()
    publish(args.output, encode(result) + b"\n", immutable=True)
    print(encode(dict(status=result["status"], origin=result["origin"])).decode())
