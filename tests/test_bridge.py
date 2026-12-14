import copy
import tempfile
import unittest
from pathlib import Path

from workers.bridge import Outbox, compile_batch

DIGEST = "sha256:" + "1" * 64
ROUTE = "gw/pool/chat"


def batch():
    base = dict(source="events", boot="boot", logical="private-logical")
    rows = [
        dict(base, seq=1, timeMs=1000, kind="arrival", deadlineMs=5000),
        dict(base, seq=2, timeMs=1001, kind="attempt", attempt=1),
        dict(base, seq=3, timeMs=1100, kind="execution", attempt=1, work="shared",
             inputTokens=4000, hitTokens=800, generatedTokens=3),
        dict(base, seq=4, timeMs=1200, kind="terminal", attempt=1, firstMs=1100, lastMs=1190,
             outputTokens=3, outcome="delivered")
    ]
    stream = dict(route=ROUTE, model="chat", target="blue", revision=3, group="unified",
                  sources=[["events", "boot", 1, 4]], events=rows)
    return dict(kind="events", cluster="east", generation=2, start=1, end=31, watermark=35,
                streams=[stream], outputs=["usage", "deployment", "plan", "shadow"],
                snapshot=DIGEST, plan="plan", healthy=True)


class Bridge(unittest.TestCase):
    def setUp(self):
        self.requirements = dict(ID="plan", NextEnd=31, Digest=DIGEST, Groups=[ROUTE],
                                 TTFTms=1000, TPOTms=50, MinSamples=1)

    def compile(self, value):
        return list(compile_batch(value, bytes(32), lambda path, body=None: self.requirements))

    def test_private_aggregates_and_stable_ids(self):
        data = batch()
        tasks = self.compile(data)
        self.assertEqual(len(tasks), 4)
        self.assertNotIn("private-logical", str(tasks))
        rows = data["streams"][0]["events"]
        rows.reverse()
        rows.append(rows[0])
        self.assertEqual(self.compile(data), tasks)
        result = {path: body for path, body, _ in tasks}
        self.assertEqual(result["/v1/insights/usage"]["Models"][0]["Output"], 3)
        self.assertEqual(result["/v1/compute/windows"]["Window"]["Joint"], 1)
        self.assertEqual(result["/v1/plans/plan/windows"]["groups"][0]["TTFT"], 100)

    def test_parallel_observer_after_other_instance_advanced(self):
        value = batch()
        first = self.compile(value)
        self.requirements["NextEnd"] += 30
        self.assertEqual(first, self.compile(value))

    def test_drain_is_bounded(self):
        ids = [f"id-{i:03d}" for i in range(110)]
        self.requirements = dict(Route=ROUTE, Plan=DIGEST, GrantID="stop", Tickets=ids[:48], Since=10, Active=110)
        v = dict(kind="drain", route=ROUTE, plan=DIGEST, grant="stop", watermark=15, queued=0,
                 retrying=0, inFlight=0, kv=0, executions=[dict(id=i, terminal=True, released=True) for i in ids])
        tasks = self.compile(v)
        self.assertEqual([body["Terminal"] for _, body, _ in tasks], [ids[:48]])
        self.requirements.update(Active=62, Tickets=ids[48:96])
        self.assertEqual(self.compile(v)[0][1]["Terminal"], ids[48:96])
        self.requirements["Since"] = 15
        with self.assertRaises(ValueError):
            self.compile(v)

    def test_incomplete_and_duplicate(self):
        v = batch()
        v["streams"].append(copy.deepcopy(v["streams"][0]))
        with self.assertRaises(ValueError):
            self.compile(v)
        v = batch()
        v["streams"][0]["events"].pop()
        with self.assertRaises(ValueError):
            self.compile(v)
        v["streams"][0]["sources"][0][-1] = 3
        tasks = self.compile(v)
        self.assertFalse(next(body["mature"] for path, body, _ in tasks if path.startswith("/v1/plans")))
        self.requirements["Groups"].append("protected/high")
        result = self.compile(batch())
        self.assertFalse(next(body["mature"] for path, body, _ in result if path.startswith("/v1/plans")))

    def test_outbox_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "state"
            tasks = self.compile(batch())
            out = Outbox(path)
            out.enqueue("first", "a", tasks)
            out.flush(lambda *args: (_ for _ in ()).throw(OSError()), 100)
            out.db.close()
            out = Outbox(path)
            self.addCleanup(out.db.close)
            out.enqueue("first", "a", tasks)
            with self.assertRaises(ValueError):
                out.enqueue("first", "changed", tasks)
            delivered = []
            out.flush(lambda *args: delivered.append(args), 500)
            out.flush(lambda *args: delivered.append(args), 501)
            self.assertEqual(len(delivered), 4)

    def test_drain_only_terminal_releases(self):
        self.requirements = dict(Route=ROUTE, Plan=DIGEST, GrantID="stop", Tickets=["one"], Since=10)
        v = dict(kind="drain", route=ROUTE, plan=DIGEST, grant="stop", watermark=15, queued=0,
                 retrying=0, inFlight=0, kv=0, executions=[dict(id="one", terminal=True, released=False)])
        with self.assertRaises(ValueError):
            self.compile(v)
        v["executions"][0]["released"] = True
        self.assertEqual(self.compile(v)[0][1]["Terminal"], ["one"])

    def test_restart_detects_retimed_events_and_gap(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            sink = Sink(self.requirements)
            source = batch()
            self.assertEqual(self.send(root, sink, source), 0)
            self.requirements["NextEnd"] = 61
            retimed = shifted(30, 0)
            self.assertEqual(self.send(root, sink, retimed), 1)
            self.assertEqual(len(sink.sent), 4)
            self.assertEqual(self.send(root, sink, shifted(30, 5)), 1)
            self.assertEqual(len(sink.sent), 4)
            self.assertEqual(self.send(root, sink, shifted(30, 4)), 0)
            self.assertEqual(len(sink.sent), 8)
            self.assertEqual(sink.sent[-2][1]["streams"], [{"source":"events","boot":"boot","first":5,"last":8}])

    def send(self, root, sink, value, name="a"):
        from workers.bridge import cycle, encode
        out = Outbox(root / name)
        file = root / (str(value["end"]) + ".json")
        file.write_bytes(encode(value))
        try:
            return cycle(root, out, bytes(32), sink)
        finally:
            out.db.close()

    def test_poison_file_isolated_on_both_replicas(self):
        from workers.bridge import encode
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            sink = Sink(self.requirements)
            bad = batch()
            bad["streams"][0]["route"] = None
            (root/"bad.json").write_bytes(encode(bad))
            for name in ("a","b","a"):
                self.assertEqual(self.send(root, sink, batch(), name), 1)
                out = Outbox(root/name)
                self.addCleanup(out.db.close)
                self.assertEqual(len(out.status()["rejected"]), 1)
            self.assertEqual(len(sink.sent), 8)

    def test_reuse_between_reports_does_not_double_meter(self):
        from workers.bridge import cycle, encode
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            sink = Sink(self.requirements)
            out = Outbox(root/"queue")
            self.addCleanup(out.db.close)
            events = batch()
            events.update(limits=self.requirements)
            for index, purpose in enumerate(("plan", "usage", "usage")):
                events["outputs"] = [purpose]
                (root/f"{index}.json").write_bytes(encode(events))
                self.assertEqual(cycle(root, out, bytes(32), sink), 0)
            self.assertEqual([path for path, _ in sink.sent], ["/v1/plans/plan/windows", "/v1/insights/usage"])
            self.assertEqual(out.status()["streams"], [dict(source="events", boot="boot", last=4)])

    def test_usage_uses_execution_clock(self):
        data = batch()
        data.update(outputs=["usage"], limits=self.requirements)
        rows = data["streams"][0]["events"]
        rows[0].update(timeMs=30500,deadlineMs=34000)
        rows[1].update(timeMs=32000)
        rows[2].update(timeMs=32200)
        rows[3].update(timeMs=32400,firstMs=32200,lastMs=32290)
        self.assertEqual(self.compile(data), [])
        data.update(usageWindow={"start":31,"end":35})
        usage = self.compile(data)[0][1]
        self.assertEqual((usage["Start"],usage["End"],usage["FirstMS"],usage["LastMS"]), (31,35,32200,32200))
        self.assertEqual(usage["Models"],[dict(Model="chat",Input=4000,Output=3)])

    def test_raw_events_and_terminal_validation(self):
        data = batch()
        data.update(kind="inference.v1")
        part = data["streams"][0]
        rows = part.pop("events")
        for row, event in zip(rows, ("client.request","gateway.start","engine.work","client.last_frame")):
            row.pop("kind")
            row["event"] = event
        part["records"] = rows
        self.assertEqual(self.compile(data), self.compile(batch()))
        v = batch()
        p = v["streams"][0]
        p["events"].extend([dict(p["events"][1],attempt=2,seq=5,timeMs=1400),
                            dict(p["events"][2],attempt=2,seq=6,timeMs=1410,work="second"),
                            dict(p["events"][3],attempt=2,seq=7,outputTokens=0,timeMs=1420,firstMs=0,lastMs=0)])
        p["sources"][0][-1] = 7
        with self.assertRaises(ValueError):
            self.compile(v)

    def test_lost_page_response_and_takeover(self):
        ids = [f"id-{i:03d}" for i in range(110)]
        v = dict(kind="drain",route=ROUTE,plan=DIGEST,grant="stop",watermark=15,queued=0,retrying=0,
                 inFlight=0,kv=0,executions=[dict(id=i,terminal=True,released=True) for i in ids])
        from workers.bridge import cycle, encode
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root/"proof.json").write_bytes(encode(v))
            for n, expected in enumerate([62,14,0,0]):
                out = Outbox(root/str(n))
                self.addCleanup(out.db.close)
                self.assertEqual(cycle(root,out,bytes(32),Gateway(ids)), int(n<3))
                self.assertEqual(len(ids),expected)


def shifted(delta, offset):
    v = batch()
    for k in ("start","end","watermark"):
        v[k] += delta
    part = v["streams"][0]
    part["sources"][0][2:] = [offset+1,offset+4]
    for row in part["events"]:
        row["seq"] += offset
        if offset:
            row["logical"] += str(offset)
            if "work" in row:
                row["work"] += str(offset)
        for k in ("timeMs","deadlineMs","firstMs","lastMs"):
            if k in row:
                row[k] += delta*1000
    return v


class Sink:
    gateway = False

    def __init__(self, requirements):
        self.requirements = requirements
        self.sent = []

    def __call__(self, path, body=None, revision=None):
        if path.endswith("requirements"):
            return self.requirements
        self.sent.append((path,body))
        return {}


class Gateway:
    gateway = True

    def __init__(self, ids):
        self.ids = ids

    def __call__(self, path, body=None, revision=None):
        if path.endswith("pending"):
            return dict(Route=ROUTE,Plan=DIGEST,GrantID="stop",Since=10,Active=len(self.ids),Tickets=self.ids[:48])
        if self.ids:
            assert body["Terminal"] == self.ids[:48]
            del self.ids[:48]
            raise OSError("unconfirmed")
        return {}


class Upgrade(unittest.TestCase):
    def test_existing_batches_rebuild_watermarks_before_new_files(self):
        import hashlib
        import json
        import sqlite3
        import subprocess
        import sys
        from workers.bridge import cycle, encode

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            path = root / "state"
            old = sqlite3.connect(path)
            old.executescript("""
                CREATE TABLE batches(name TEXT PRIMARY KEY, digest TEXT NOT NULL);
                CREATE TABLE spool(key TEXT PRIMARY KEY,payload BLOB NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,
                    due INTEGER NOT NULL DEFAULT 0,state TEXT NOT NULL DEFAULT 'pending',receipt TEXT);
            """)
            original = encode(batch())
            old.execute("INSERT INTO batches VALUES('z-old.json',?)", (hashlib.sha256(original).hexdigest(),))
            old.execute("INSERT INTO spool VALUES('old',?,1,10,'sent',?)",(b"older", "a"*64))
            old.execute("INSERT INTO spool VALUES('failed',?,12,10,'dead','OSError')",(encode(["/v1/other",{},None]),))
            old.commit()
            old.close()
            sender = Sink(dict(ID="plan", NextEnd=61, Digest=DIGEST, Groups=[ROUTE], TTFTms=1000, TPOTms=50))
            command = [sys.executable,"-B","-m","workers.bridge","--db",str(path)]
            def cli(*args):
                return json.loads(subprocess.check_output([*command,*args]))
            self.assertEqual(cli("--status")["migrationPending"],1)
            (root/"a-bad.json").write_bytes(encode(shifted(30,0)))
            (root/"z-old.json").write_bytes(original)
            out = Outbox(path)
            self.assertEqual(cycle(root,out,bytes(32),sender),1)
            out.db.close()
            self.assertEqual(sender.sent,[])
            self.assertEqual(cli("--status")["migrationPending"],0)
            self.assertEqual(cli("--status")["streams"][0]["last"],4)
            self.assertEqual(cli("--archive")["compacted"],1)
            self.assertEqual(cli("--retry","failed")["queued"],"failed")
            out = Outbox(path)
            out.flush(sender,100)
            self.assertEqual(sender.sent,[("/v1/other",{})])
            self.assertEqual(out.status()["counts"],{"sent":2})
            self.assertEqual(out.archive(),1)
            out.db.close()
            self.assertEqual(cli("--status")["streams"][0]["last"],4)
            self.assertEqual(cli("--archive")["compacted"],0)
            subprocess.run([*command,"--probe","live"],check=True)
            self.assertNotEqual(subprocess.run([*command,"--probe","ready"]).returncode,0)
