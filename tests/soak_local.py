"""Wall-clock soak of an isolated local mTLS control plane. See docs/soak.md."""

import argparse
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack
from http.client import HTTPSConnection
from contextlib import closing
import ssl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from urllib.request import Request

import integration as fixture


SITES = tuple(f"site-{i:03d}" for i in range(100))
DAY = 86400
REVIEW_SEC = 300
MIB = 1024 * 1024


class Failure(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Failure(message)


class HeartbeatPhases:
    def __init__(self, status):
        self.status = status
        self.status["heartbeatMS"] = {}
        self.last = self.start = time.monotonic()

    def mark(self, name):
        now = time.monotonic()
        self.status["heartbeatMS"][name] = math.ceil((now-self.last)*1000)
        self.last = now

    def visible(self, previous):
        # The API timestamp is truncated to seconds. Keep the full uncertainty.
        visible = 1000 + math.ceil((self.last-self.start)*1000)
        self.status["maxVisibleMS"] = max(previous, visible)
        require(0 <= visible <= 10000, "heartbeat visibility exceeded 10s")
        return visible


COUNTERS = frozenset("""
infershift_runtime_gc_cycles_total infershift_runtime_gc_cpu_seconds_total
infershift_runtime_sched_p99_seconds infershift_runtime_heap_bytes infershift_runtime_goroutines
infershift_http_microseconds_total process_cpu_seconds_total process_resident_memory_bytes
etcd_disk_wal_fsync_duration_seconds_sum etcd_disk_wal_fsync_duration_seconds_count
etcd_disk_backend_commit_duration_seconds_sum etcd_disk_backend_commit_duration_seconds_count
etcd_server_slow_read_indexes_total etcd_server_slow_apply_total etcd_mvcc_db_total_size_in_bytes
""".split())


def runtime_counters(raw):
    values = {}
    for line in raw.decode().splitlines():
        pair = line.split()
        if len(pair) == 2 and pair[0] in COUNTERS:
            value = float(pair[1])
            if math.isfinite(value) and value >= 0:
                values[pair[0]] = value
    return values


class Timeline:
    def __init__(self, wall, mono):
        self.wall, self.mono = wall, mono
        self.last_wall, self.last_mono = wall, mono
        self.max_gap = 0

    def sample(self, wall, mono):
        dw, dm = wall - self.last_wall, mono - self.last_mono
        self.max_gap = max(self.max_gap, dw, dm)
        require(0 <= min(dw, dm) and self.max_gap <= 5, "watchdog gap or clock reversal")
        require(abs(dw - dm) < 1, "wall clock jump or sleep")
        self.last_wall, self.last_mono = wall, mono
        return min(wall - self.wall, mono - self.mono)


def write_status(path, status, first=False):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        try:
            tmp.write(fixture.packed(dict(status, updatedAt=time.time())) + b"\n")
            tmp.flush()
            os.fsync(tmp.fileno())
            if first:
                os.link(tmp.name, path)
            else:
                os.replace(tmp.name, path)
        finally:
            Path(tmp.name).unlink(missing_ok=True)


def probe(path):
    # Include subprocesses (e.g. a temporary etcd) in the timeout boundary.
    with subprocess.Popen([path], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, start_new_session=True) as proc:
        try:
            code = proc.wait(timeout=15)
        except subprocess.TimeoutExpired as exc:
            raise Failure("external probe timeout") from exc
        finally:
            if proc.returncode != 0:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        require(code == 0, f"external probe exit {code}")


def renewal_samples(output):
    matches = re.findall(r"\brenewal-4096-ns (\d+) (\d+) (\d+)$", output, re.M)
    require(len(matches) == 1 and output.count("renewal-4096-ns") == 1 and
            "isolated mTLS issuer and independent gateway readback" in output and
            "--- PASS: TestRenewalProbe4096 " in output and output.endswith("\nPASS\n"),
            "missing signed renewal evidence")
    samples = [int(n) for n in matches[0]]
    require(all(0 < n < 3500000000 for n in samples), "renewal deadline")
    return samples


def renewal_probe():
    # This real-clock test owns its two ephemeral etcd members. Run off the
    # heartbeat thread, with its own process group and bounded CPU contention.
    cmd = [fixture.ROOT / "bin/compute.test", "-test.count=1", "-test.timeout=75s",
           "-test.run=^TestRenewalProbe4096$", "-test.v"]
    # One process hosts both services and all regional handlers. Budget
    # two scheduler threads each for dispatcher and isolated issuer.
    env = dict(os.environ, GOMAXPROCS="4", INFERSHIFT_LARGE_TEST="1",
               INFERSHIFT_REMOTE_SIGNER="1", INFERSHIFT_RENEWAL_PROBE="1",
               INFERSHIFT_RENEWAL_STRESS="1")
    with subprocess.Popen(cmd, cwd=fixture.ROOT / "internal/compute", env=env, start_new_session=True,
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True) as proc:
        try:
            output, _ = proc.communicate(timeout=80)
        except subprocess.TimeoutExpired as exc:
            raise Failure("renewal probe timed out") from exc
        finally:
            if proc.returncode != 0:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        if proc.returncode:
            print(output[-16384:], file=sys.stderr, flush=True)
            reason = [line for line in output.splitlines() if "atomic_scale_test.go:" in line and
                      "contention end" not in line]
            raise Failure(f"renewal probe exit {proc.returncode} {reason[-1] if reason else output[-190:]}")
        return renewal_samples(output)


def check_hot(row, samples, status):
    require(row["Status"] == "CANDIDATE" and row["PhysicalGPUs"] == 0 and row["Samples"] == 1
            and row["EligiblePools"] == 128 and row["AssignedRPS"] == 6400
            and row["DemandRPS"] == 100000 and row["UnassignedRPS"] == 93600,
            "hot-set assignment mismatch")
    for field in ("FrozenDigest", "ResultDigest"):
        digest = row[field]
        require(digest and status.setdefault("hot" + field, digest) == digest, "hot-set digest drift")
    samples.append(row["MaxMS"])
    ranked = sorted(samples)
    status.update(hotChecks=len(samples), hotP95MS=ranked[math.ceil(.95 * len(samples)) - 1],
                  hotP99MS=ranked[math.ceil(.99 * len(samples)) - 1], hotMaxMS=ranked[-1])
    require(ranked[0] >= 0 and status["hotP95MS"] <= 10000 and status["hotP99MS"] <= 20000
            and ranked[-1] <= 30000, "hot-set latency budget exceeded")


def sample(at):
    return dict(At=at, GPUs=800, Util=75, KV=65, RPS=1000, TTFT=270, TPOT=20,
                Active=3, Healthy=True, Drained=False, Peers=[])


def verify(page, history, now):
    rows = page["Clusters"]
    require(not page["Next"] and sorted(c["ID"] for c in rows) == list(SITES),
            "missing or duplicate sites")
    require(0 <= now - history[-1]["At"] < 75, "stale or future heartbeat")
    for row in rows:
        require(row["State"] == "ACTIVE" and row["Version"] == 2 and not row["Alarms"],
                f"unexpected state or alarm at {row['ID']}")
        require(row["History"] == history, f"history mismatch at {row['ID']}")


def stop(process):
    process.terminate()
    try:
        process.wait(timeout=6)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)
        raise Failure("child did not stop gracefully")


class Control(fixture.Integration):
    test_edge = test_guarded = None

    def ssl_command(self, *args):
        # Integration issues one-day leaf certificates. Setup and final readback need headroom.
        cmd = ["openssl", *args]
        if "-days" in cmd:
            cmd[cmd.index("-days") + 1] = "2"
        return subprocess.run(cmd, cwd=self.root, check=True, timeout=10, capture_output=True).stdout

    def token(self, role):
        return self.tokens[role]

    def rotate(self, *roles):
        for role in roles:
            self.tokens[role] = super().token(role)

    def start(self, name, *cmd):
        proc = subprocess.Popen(cmd, cwd=self.root, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL,
                                env={k: v for k, v in os.environ.items() if not k.startswith("ETCD_")})
        self.stack.callback(stop, proc)
        self.processes[name] = proc

    def open(self, options, stack):
        self.stack, self.processes, self.urls, self.tokens = stack, {}, {}, {}
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="infershift-soak-")))
        self.ssl_command("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                         "-subj", "/CN=Local", "-addext", "keyUsage=critical,keyCertSign,cRLSign",
                         "-keyout", "ca.key", "-out", "ca.crt")
        self.issue("etcd")
        self.issue("service")
        self.client = self.issue("ingress")
        cert = self.ssl_command("x509", "-in", "ingress/tls.crt", "-outform", "DER")
        self.thumbprint = fixture.encode(hashlib.sha256(cert).digest())
        self.ssl_command("genpkey", "-algorithm", "ed25519", "-out", "identity.key")
        self.ssl_command("pkey", "-in", "identity.key", "-pubout", "-out", "identity.pub")
        db, peer = "https://" + fixture.address(), "http://" + fixture.address()
        self.start("etcd", options.etcd, "--name", "local", "--data-dir", "control.data",
                   "--listen-client-urls", db, "--advertise-client-urls", db,
                   "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
                   "--initial-cluster", "local=" + peer, "--cert-file", "etcd/tls.crt",
                   "--key-file", "etcd/tls.key", "--trusted-ca-file", "ca.crt",
                   "--client-cert-auth", "--log-level", "fatal", "--snapshot-count", "1000",
                   "--max-snapshots", "2", "--max-wals", "2", "--auto-compaction-mode",
                   "periodic", "--auto-compaction-retention", "5m",
                   "--quota-backend-bytes", str(1024 * MIB))
        self.wait(lambda: self.ready("etcd", db + "/health"))
        config = dict(Endpoints=[db], Guarded=False, Trust=1, Rate=40, ClockErrorMS=100,
                      Issuer="issuer", KeyID="current", TokenIssuer="test", Audience="",
                      ControllerURI="spiffe://local/service", IngressURI="spiffe://local/ingress",
                      Gateways={}, Routes={})
        (self.root / "control.json").write_bytes(fixture.packed(config))
        args = [options.binary, "-config", "control.json", "-credentials", "."]
        bundle = fixture.ROOT / "examples/control/bundle.json"
        self.snapshot = json.loads(subprocess.check_output(
            [*args, "-mode", "publish", "-bundle", bundle], cwd=self.root, timeout=20,
            stderr=subprocess.DEVNULL))["Snapshot"]
        for name in ("api", "planner"):
            addr = fixture.address()
            self.urls[name] = "https://" + addr
            self.start(name, *args, "-mode", name, "-listen", addr)
            self.wait(lambda: self.ready(name, self.urls[name] + "/readyz"))
        self.frozen = json.loads(subprocess.check_output([options.scale, "-dump"], timeout=15))
        self.pool = stack.enter_context(ThreadPoolExecutor(max_workers=8))
        self.tls = ssl.create_default_context(cafile=self.root / "ca.crt")
        self.tls.load_cert_chain(self.root / "ingress/tls.crt", self.root / "ingress/tls.key")
        self.rotate("operator")
        self.commands = {}
        for i, key in enumerate(SITES):
            cfg = dict(ID=key, Name=key, Region=f"region-{i//5}", Pool=f"pool-{i}",
                       Engine="vllm", Source="observer", LatE3=0, LonE3=0)
            cmd = dict(RequestID="register-" + key, Action="REGISTER", AlarmID="", Version=0,
                       Config=cfg, Rules=dict(Util=90, KV=90, TTFT=1000, TPOT=60))
            self.call("/v1/clusters", cmd, "operator", 200, '"0"')
            self.commands[key] = dict(cmd, RequestID="activate-" + key, Action="ACTIVATE", Version=1)
        self.history = []
        self.hot_samples = []
        self.scale = options.scale
        self.blob_db, self.pending_blob = db, ""

    def blob_probe(self, status, stage):
        cmd = [fixture.ROOT / "bin/soakblob", "-endpoint", self.blob_db, "-previous", self.pending_blob]
        if stage:
            cmd.append("-stage")
        digest = subprocess.check_output(cmd, cwd=self.root, timeout=9, text=True).strip()
        require(len(digest) == (64 if stage else 0), "missing blob probe result")
        if self.pending_blob:
            status["blobGCChecks"] += 1
            require(status["blobGCRemoved"] >= status["blobGCChecks"], "missing collector accounting")
        self.pending_blob = digest
        status["blobGCStaged"] += int(stage)

    def ready(self, name, url):
        rc = self.processes[name].poll()
        require(rc is None, f"{name} exit {rc}")
        with self.client.open(url, timeout=2) as response:
            return response.status == 200

    def health(self, status):
        for name, url in self.urls.items():
            require(self.ready(name, url + "/readyz"), name + " unavailable")
        with self.client.open(self.urls["planner"] + "/metrics", timeout=2) as response:
            metrics = dict(line.split() for line in response.read().decode().splitlines()
                           if line.startswith(("infershift_fleet_", "infershift_blob_gc_")))
        sweeps = int(metrics["infershift_blob_gc_sweeps_total"])
        removed = int(metrics["infershift_blob_gc_objects_removed_total"])
        require(int(metrics["infershift_blob_gc_errors_total"]) == 0 and sweeps >= max(1, status["blobGCSweeps"])
                and removed >= status["blobGCRemoved"], "blob collector failure or restart")
        status.update(blobGCSweeps=sweeps, blobGCRemoved=removed,
                      lastBlobGCAt=int(metrics["infershift_blob_gc_last_success_seconds"]))
        last = int(metrics["infershift_fleet_last_scan_seconds"])
        require(int(metrics["infershift_fleet_scan_errors_total"]) == 0, "planner scan errors")
        status["lastPlannerScanAt"] = last

    def server_time(self):
        # The API derives time from its process clock. Avoid timestamping samples in its future.
        req = Request(self.urls["api"] + "/v1/stream",
                      headers={"Authorization": "Bearer " + self.token("auditor")})
        with self.client.open(req, timeout=3) as response:
            require(response.readline().startswith(b"id: ") and
                    response.readline().strip() == b"event: refresh", "missing clock event")
            return int(response.readline().removeprefix(b"data: "))

    def diagnostic_snapshot(self):
        # Diagnostic scrapes do not supply acceptance evidence or mask a failure.
        out = {}
        for name, url in dict(self.urls, etcd=self.blob_db).items():
            try:
                with self.client.open(url + "/metrics", timeout=1) as reply:
                    out[name] = runtime_counters(reply.read(2 * MIB))
            except (ValueError, OSError, TimeoutError):
                out[name] = None
        return out

    def heartbeat(self, status):
        status["runtimeBefore"] = self.diagnostic_snapshot()
        try:
            return self.measured_heartbeat(status)
        finally:
            status["runtimeAfter"] = self.diagnostic_snapshot()

    def measured_heartbeat(self, status):
        self.rotate("observer", "auditor")
        status["tokenBatches"] += 1
        self.health(status)
        phases = HeartbeatPhases(status)
        at = self.server_time()
        phases.mark("clock")
        require(abs(time.time() - at) < 5, "API clock skew")
        require(0 <= at - status["lastPlannerScanAt"] < 20, "planner scan stale")
        require(0 <= at - status["lastBlobGCAt"] <= 120, "blob collector stale")
        first = not self.history
        version = 1 if first else 2
        if not first:
            gap = at - self.history[-1]["At"]
            status["maxHeartbeatGapSec"] = max(status["maxHeartbeatGapSec"], gap)
            require(0 < gap <= status["intervalSec"] + 5, "heartbeat gap")
        self.history = [*self.history[-59:], sample(at)]

        def send(key, conn):
            body = dict(RequestID=f"beat-{at}-{key}", ID=key, Version=version,
                        Sample=self.history[-1])
            result = self.call("/v1/telemetry", body, "observer", 200, f'"{version}"', connection=conn)[0]
            require(result["ID"] == key and result["Version"] == version, "bad receipt")
            if first:
                self.call("/v1/clusters", self.commands[key], "operator", 200, '"1"', connection=conn)

        def burst(offset):
            # Use one authenticated connection per sender and window. No retry
            # on a dropped response. The same API contract checks still apply.
            with closing(HTTPSConnection(self.urls["api"].removeprefix("https://"),
                                         timeout=6, context=self.tls)) as conn:
                for key in SITES[offset::8]:
                    send(key, conn)

        try:
            list(self.pool.map(burst, range(8)))
        finally:
            phases.mark("submit")
        try:
            page = self.call("/v1/fleet?after=", role="auditor")[0]
        finally:
            phases.mark("readback")
        verify(page, self.history, self.server_time())
        phases.mark("verify")
        visible = phases.visible(status["maxVisibleMS"])
        status.update(lastHeartbeatAt=at, windows=status["windows"] + 1,
                      reports=status["reports"] + len(SITES))
        return visible

    def review(self, status, external):
        self.rotate("operator", "sre")
        status["phase"] = "planner"
        key = "drill-" + str(status["windows"])
        spec = dict(RequestID=key, Snapshot=self.snapshot, Class="chat",
                    Domains=["idc-a"], RPS=35, ThresholdBPS=9900)
        uri = "/v1/insights/drills"
        self.call(uri, spec, "operator", 202)
        detail = uri + "/" + key
        self.wait(lambda: self.call(detail)[0]["State"] == "DONE")
        trial = self.call(detail)[0]["Records"][0]
        require(trial["Domain"] == "idc-a" and trial["Result"]["Predicted"]["Logical"] == 1050,
                "planner drill mismatch")
        status["plannerChecks"] += 1

        status["phase"] = "partitions"
        begin = time.monotonic()
        request = dict(RequestID="review-" + str(status["windows"]), Input=self.frozen)
        result = self.call("/v1/insights/partitions", request)[0]
        require(result["Pools"] == 2000 and result["Verdict"] == "CANDIDATE"
                and result["Demand"] == sum(result["Assigned"].values()) == 100000,
                "partition result mismatch")
        for field in ("FrozenDigest", "ResultDigest"):
            digest = result[field]
            require(digest and status.setdefault(field, digest) == digest, field + " drift")
        status["partitionChecks"] += 1
        status["maxPartitionMS"] = max(status["maxPartitionMS"], math.ceil(1000 * (time.monotonic() - begin)))
        status["phase"] = "hot"
        hot = subprocess.check_output([self.scale, "-workers", "8", "-affected", "128", "-rounds", "1"],
                                      timeout=32, stderr=subprocess.DEVNULL)
        check_hot(json.loads(hot), self.hot_samples, status)
        if external:
            status["phase"] = "probe"
            probe(external)
            status["probeChecks"] += 1
            if external.samefile(Path(__file__).with_name("soak_probe.sh")):
                status["probeCPUGenerations"] = status["probeChecks"] * 3
                status["probeManagedFixtureCompletions"] = status["probeChecks"] * 2
                status["probeFollowCompletions"] = status["probeChecks"] * 3


def disk_check(root, status):
    total = 0
    for path in root.rglob("*"):
        try:
            total += path.stat().st_size
        except FileNotFoundError:
            continue  # etcd rotates WAL files while the snapshot is collected.
    status["peakTempBytes"] = max(status["peakTempBytes"], total)
    require(total < 1536 * MIB and shutil.disk_usage(root).free >= 512 * MIB,
            "temporary storage budget exceeded")


def run(options, status, stopped):
    control = Control()
    latencies = []
    with ExitStack() as stack:
        control.open(options, stack)
        worker = stack.enter_context(ThreadPoolExecutor(max_workers=1))
        renewal = None
        if status.get("renewalEnabled"):
            background = stack.enter_context(ThreadPoolExecutor(max_workers=1))
        clock = Timeline(time.time(), time.monotonic())
        status.update(state="running", startedAt=clock.wall, phase="heartbeat")
        write_status(options.status, status)

        def tick():
            require(not stopped, "interrupted")
            for name, process in control.processes.items():
                rc = process.poll()
                require(rc is None, f"{name} exit {rc}")
            wall, mono = time.time(), time.monotonic()
            status["clockDriftSec"] = round((wall-clock.wall)-(mono-clock.mono), 4)
            status["lastTickGapSec"] = round(max(wall-clock.last_wall, mono-clock.last_mono), 4)
            elapsed = clock.sample(wall, mono)
            status.update(elapsedSec=round(mono - clock.mono, 3), wallSec=round(wall - clock.wall, 3),
                          maxWatchdogGapSec=round(clock.max_gap, 3))
            return elapsed

        def monitored(fn, *args):
            future = worker.submit(fn, *args)
            while not wait([future], timeout=1).done:
                tick()
            tick()
            return future.result()

        for target in range(0, options.duration + 1, options.interval):
            while (remaining := target - tick()) > 0:
                time.sleep(min(remaining, 1))
            require(-remaining <= 5, "missed heartbeat deadline")
            status["phase"] = "heartbeat"
            latencies.append(monitored(control.heartbeat, status))
            status["visibleP99MS"] = sorted(latencies)[math.ceil(.99 * len(latencies)) - 1]
            if target < options.duration and target % REVIEW_SEC == 0:
                monitored(control.review, status, options.probe)
            if status.get("blobGCEnabled") and target % REVIEW_SEC == 0:
                status["phase"] = "blob-probe"
                monitored(control.blob_probe, status, target < options.duration)
            evidence = {}
            if status.get("renewalEnabled"):
                samples = []
                if renewal is not None and renewal.done():
                    samples = renewal.result()
                    renewal = None
                    status["renewalChecks"] += 1
                    status["renewalWorstNS"] = max(status["renewalWorstNS"], *samples)
                if target % REVIEW_SEC == 0:
                    require(renewal is None, "overlapping renewal probes")
                    if target < options.duration:
                        renewal = background.submit(renewal_probe)
                elif target % REVIEW_SEC >= 90:
                    require(renewal is None, "late renewal probe")
                evidence = dict(renewalNS=samples)
            disk_check(control.root, status)
            tick()
            status["phase"] = "waiting"
            write_status(options.status, status)
            if options.status:
                print(json.dumps(dict(window=status["windows"], at=status["lastHeartbeatAt"],
                                      elapsed=status["elapsedSec"], visibleMS=latencies[-1],
                                      heartbeatMS=status["heartbeatMS"], runtime=status["runtimeAfter"],
                                      followCompletions=status.get("probeFollowCompletions"),
                                      reports=status["reports"], probeChecks=status["probeChecks"],
                                      hotChecks=status["hotChecks"], blobGCSweeps=status["blobGCSweeps"],
                                      blobGCStaged=status["blobGCStaged"], blobGCChecks=status["blobGCChecks"],
                                      blobGCRemoved=status["blobGCRemoved"], lastBlobGCAt=status["lastBlobGCAt"], **evidence)),
                      flush=True)
        checks = math.ceil(options.duration / REVIEW_SEC)
        require(tick() >= options.duration and status["windows"] == 1 + options.duration // options.interval
                and status["plannerChecks"] == status["partitionChecks"] == status["hotChecks"] == checks
                and status["probeChecks"] == (checks if options.probe else 0),
                "incomplete coverage")
        if status.get("blobGCEnabled"):
            require(status["blobGCChecks"] == options.duration // REVIEW_SEC
                    and status["blobGCStaged"] == checks, "incomplete blob readback")
        if status.get("renewalEnabled"):
            require(renewal is None and status["renewalChecks"] == checks, "incomplete renewal probes")
        status["phase"] = "cleanup"
    require(not stopped, "interrupted")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--status", required=True, type=Path, help="new JSON status file")
    parser.add_argument("--etcd", type=Path, default=os.environ.get("ETCD_BIN") or shutil.which("etcd"))
    parser.add_argument("--binary", type=Path, default=fixture.ROOT / "bin/infershift")
    parser.add_argument("--scale", type=Path, default=fixture.ROOT / "bin/scale")
    parser.add_argument("--probe", type=Path, help="absolute executable, no arguments, 15s timeout")
    parser.add_argument("--renewal", action="store_true", help="run the isolated 4096-route renewal probe every 300s")
    parser.add_argument("--duration", type=int, default=DAY, help="elapsed seconds, 86400 by default")
    parser.add_argument("--interval", type=int, choices=(10, 15, 20, 30), default=30)
    options = parser.parse_args(argv)
    if not 0 < options.duration <= DAY or options.duration % options.interval:
        parser.error("--duration must be a positive multiple of --interval up to 86400")
    if options.renewal:
        if not options.probe or not options.probe.is_file() or not options.probe.samefile(Path(__file__).with_name("soak_probe.sh")):
            parser.error("--renewal requires the built-in --probe")
        if not os.access(fixture.ROOT / "bin/compute.test", os.X_OK):
            parser.error("--renewal requires make soak-probe")
        if 0 < options.duration % REVIEW_SEC < 90:
            parser.error("the final renewal probe requires at least 90 seconds")
    if options.probe and not options.probe.is_absolute():
        parser.error("--probe must be absolute")
    for name in ("etcd", "binary", "scale", "probe"):
        path = getattr(options, name)
        if name == "probe" and path is None:
            continue
        if not path or not path.is_file() or not os.access(path, os.X_OK):
            parser.error(f"--{name} must point to an executable")
        setattr(options, name, path.absolute())
    if not options.status.parent.is_dir() or os.path.lexists(options.status):
        parser.error("provide a new --status path in an existing directory")
    return options


def main():
    options = parse_args()
    os.umask(0o077)
    os.environ["ETCD_BIN"] = str(options.etcd)
    stopped = []
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, lambda signum, frame: stopped.append(signum))
    status = dict(state="starting", phase="setup", pid=os.getpid(), physicalGPUs=0, inferenceRequests=0,
                  sites=len(SITES), syntheticGPUs=80000, syntheticPools=2000, syntheticRPS=100000,
                  durationSec=options.duration, intervalSec=options.interval, elapsedSec=0, wallSec=0,
                  windows=0, reports=0, tokenBatches=0, maxVisibleMS=0, maxHeartbeatGapSec=0,
                  peakTempBytes=0, maxPartitionMS=0, plannerChecks=0, partitionChecks=0, hotChecks=0,
                  blobGCEnabled=bool(options.probe and options.probe.samefile(Path(__file__).with_name("soak_probe.sh"))),
                  blobGCSweeps=0, blobGCStaged=0, blobGCChecks=0, blobGCRemoved=0,
                  probeEnabled=bool(options.probe), probeChecks=0, error=None, dayPassed=False)
    if options.renewal:
        status.update(renewalEnabled=True, renewalChecks=0, renewalWorstNS=0)
    write_status(options.status, status, first=True)
    try:
        run(options, status, stopped)
    except Exception as exc:
        detail = type(exc).__name__
        if isinstance(exc, (Failure, AssertionError)):
            detail += ": " + str(exc)[:250]
        elif isinstance(exc, subprocess.CalledProcessError):
            detail += f" exit {exc.returncode}"
        elif isinstance(exc, OSError):
            detail += f" errno {exc.errno}"
        status.update(state="failed", error=detail)
    else:
        status.update(state="passed", dayPassed=options.duration == DAY, phase="done")
    write_status(options.status, status)
    print(json.dumps(status, sort_keys=True), flush=True)
    return int(status["state"] != "passed")


if __name__ == "__main__":
    raise SystemExit(main())
