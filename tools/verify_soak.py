"""Review a built-in soak run. Exit 0 only for a complete, consistent 24-hour record."""

import argparse
import json
import math
from pathlib import Path
import sys
import time


def require(ok, message):
    if not ok:
        raise ValueError(message)


def resource_trends(samples, interval):
    """Compare hourly low-water marks so short-lived allocation bursts do not trigger an alert."""
    width = 3600 // interval
    hours = len(samples) // width
    if hours < 3:
        return dict(state="insufficient", hours=hours)
    growth, missing = {}, []
    for service in ("api", "planner"):
        for metric, threshold in (("heap_bytes", 32 << 20), ("goroutines", 64)):
            name = service + "." + metric
            floors = []
            for hour in range(hours):
                block = samples[hour*width:(hour+1)*width]
                values = [(s.get(service) or {}).get("infershift_runtime_" + metric) for s in block]
                valid = [v for v in values if type(v) in (float, int) and math.isfinite(v) and v >= 0]
                if len(valid) * 10 < width * 9:
                    missing.append(name)
                    floors.clear()
                    continue
                floors.append(min(valid))
                if len(floors) >= 3 and floors[-3] < floors[-2] < floors[-1]:
                    delta = floors[-1] - floors[-3]
                    if delta >= threshold:
                        growth[name] = max(delta, growth.get(name, 0))
    state = "investigate" if growth else "incomplete" if missing else "stable"
    return dict(state=state, hours=hours, growth=growth, incomplete=sorted(set(missing)))


def verify(folder, now, require_blob_gc=False, require_renewal=False, require_follow=False):
    status = json.loads((folder / "status.json").read_text())
    # Infer the probe profile from the frozen run, independently of the
    # journal. An explicit profile also works on exported records.
    manifest = folder / "SHA256SUMS"
    if manifest.exists():
        require_blob_gc |= any(line.split()[-1:] in (["bin/soakblob"], ["./bin/soakblob"])
                               for line in manifest.read_text().splitlines())
        require_renewal |= any(line.split()[-1:] in (["bin/compute.test"], ["./bin/compute.test"])
                               for line in manifest.read_text().splitlines())
    if require_renewal:
        require(status.get("renewalEnabled") is True, "missing required renewal evidence")
    if require_blob_gc:
        require(status.get("blobGCEnabled") is True, "missing required blob collection evidence")
    state = status["state"]
    require(state in ("running", "passed") and status["error"] is None,
            f"{state}: {status.get('error') or status.get('phase')}")
    duration, interval, count = (status[k] for k in ("durationSec", "intervalSec", "windows"))
    require(interval in (10, 15, 20, 30) and 0 < duration <= 86400 and duration % interval == 0
            and 0 < count <= duration // interval + 1, "invalid schedule or no completed window")
    require(status["probeEnabled"] and status["sites"] == 100 and status["physicalGPUs"] == 0,
            "requires built-in local probe and 100 sites")
    finished = state == "passed"
    day = finished and duration == 86400
    require(status["dayPassed"] is day and status["maxWatchdogGapSec"] <= 5,
            "inconsistent day result or watchdog gap")
    if finished:
        require(count == duration // interval + 1 and min(status["elapsedSec"], status["wallSec"]) >= duration,
                "insufficient elapsed time or missing final window")
    else:
        require(0 <= now - status["updatedAt"] <= 90, "stale checkpoint")
    require(abs(status["updatedAt"] - status["startedAt"] - status["wallSec"]) <= 30
            and status["updatedAt"] <= now + 1, "inconsistent wall time")
    lines = (folder / "result.log").read_text().splitlines()
    require(len(lines) == count + int(finished), "journal length mismatch, retry if updating")
    if finished:
        require(json.loads(lines.pop()) == {k: v for k, v in status.items() if k != "updatedAt"},
                "final summary mismatch")
    times, visible = [], []
    samples_by_window = []
    follow = require_follow or "probeFollowCompletions" in status
    previous = 0
    sweeps, removed, last_gc = 0, 0, 0
    renewal_checks, worst = 0, 0
    for i, line in enumerate(lines):
        row = json.loads(line)
        offset = i * interval
        reviews = min(offset, duration - 1) // 300 + 1
        samples_by_window.append(row.get("runtime") or {})
        if follow or row.get("followCompletions") is not None:
            require(follow and row.get("followCompletions") == 3*reviews,
                    f"missing managed failover at window {i+1}")
        require(row["window"] == i+1 and row["reports"] == (i+1)*100
                and row["probeChecks"] == row["hotChecks"] == reviews
                and 0 < row["visibleMS"] <= 10000 and previous < row["elapsed"]
                and offset <= row["elapsed"] <= status["elapsedSec"]
                and abs(row["at"] - status["startedAt"] - offset) <= 10,
                f"invalid window {i+1}")
        if "blobGCEnabled" in status or "blobGCSweeps" in row:
            require(status.get("blobGCEnabled") is True and row["blobGCStaged"] == reviews
                    and row["blobGCChecks"] == offset // 300
                    and row["blobGCRemoved"] >= max(removed, row["blobGCChecks"])
                    and row["blobGCSweeps"] >= max(1, sweeps)
                    and row["lastBlobGCAt"] >= last_gc and 0 <= row["at"] - row["lastBlobGCAt"] <= 120,
                    f"invalid blob collection at window {i+1}")
            sweeps, removed, last_gc = row["blobGCSweeps"], row["blobGCRemoved"], row["lastBlobGCAt"]
        if status.get("renewalEnabled") or "renewalNS" in row:
            samples = row.get("renewalNS")
            require(status.get("renewalEnabled") is True and type(samples) is list,
                    f"invalid renewal profile at window {i+1}")
            if samples:
                require(len(samples) == 3 and all(type(n) is int and 0 < n < 3500000000 for n in samples)
                        and 0 < offset % 300 < 90 + interval,
                        f"invalid renewal samples at window {i+1}")
                renewal_checks += 1
                worst = max(worst, *samples)
            due = (offset + 210) // 300
            require(due <= renewal_checks <= reviews and
                    (offset % 300 != 0 or renewal_checks == offset // 300),
                    f"missing or duplicate renewal at window {i+1}")
        previous = row["elapsed"]
        times.append(row["at"])
        visible.append(row["visibleMS"])
    if status.get("blobGCEnabled"):
        require(all(status[k] == row[k] for k in ("blobGCSweeps", "blobGCRemoved", "blobGCChecks",
                                                   "blobGCStaged", "lastBlobGCAt")),
                "inconsistent blob collection summary")
    gaps = [b-a for a, b in zip(times, times[1:])]
    require(all(0 < n <= interval + 5 for n in gaps)
            and max(gaps, default=0) == status["maxHeartbeatGapSec"]
            and times[-1] == status["lastHeartbeatAt"] and previous <= status["elapsedSec"]
            and status["windows"] == status["tokenBatches"] == count
            and count*100 == status["reports"] and max(visible) == status["maxVisibleMS"]
            and sorted(visible)[math.ceil(.99*count)-1] == status["visibleP99MS"],
            "heartbeat counters, timing or latency mismatch")
    require(all(status[name] == reviews for name in ("hotChecks", "probeChecks", "partitionChecks", "plannerChecks"))
            and status["probeCPUGenerations"] == 3*reviews
            and status["probeManagedFixtureCompletions"] == 2*reviews
            and 0 <= status["hotP95MS"] <= status["hotP99MS"] <= status["hotMaxMS"] <= 30000
            and status["hotP95MS"] <= 10000 and status["hotP99MS"] <= 20000,
            "incomplete probe coverage or hot-set latency violation")
    gc = {k: status[k] for k in ("blobGCChecks", "blobGCSweeps")} if status.get("blobGCEnabled") else {}
    if follow:
        require(status.get("probeFollowCompletions") == 3*reviews, "managed failover summary mismatch")
        gc.update(followCompletions=3*reviews)
    if any(samples_by_window):
        gc["resources"] = resource_trends(samples_by_window, interval)
    if status.get("renewalEnabled"):
        require(status["renewalChecks"] == renewal_checks and status["renewalWorstNS"] == worst
                and (not finished or renewal_checks == reviews), "renewal summary mismatch")
        gc.update(renewalChecks=renewal_checks, renewalWorstNS=worst)
    return dict(**gc, state="passed" if day else "short" if finished else "running",
                windows=count, reports=status["reports"], reviews=reviews,
                elapsedSec=status["elapsedSec"], visibleP99MS=status["visibleP99MS"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, help="directory containing status.json and result.log")
    parser.add_argument("--require-blob-gc", action="store_true", help="require RC7 collection evidence even without a manifest")
    parser.add_argument("--require-renewal", action="store_true", help="require 4096-route renewal checks")
    parser.add_argument("--require-follow", action="store_true", help="require managed outage, renewal and recovery")
    parser.add_argument("--require-resources", action="store_true", help="require stable API and planner memory and goroutine trends")
    args = parser.parse_args()
    try:
        result = verify(args.folder, time.time(), args.require_blob_gc, args.require_renewal, args.require_follow)
        if args.require_resources and result["state"] == "passed":
            require(result.get("resources", {}).get("state") == "stable",
                    f"resource review required: {result.get('resources')}")
    except (KeyError, ValueError, TypeError, OSError) as exc:
        print(f"Unverified: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0 if result["state"] == "passed" else 2


if __name__ == "__main__":
    sys.exit(main())
