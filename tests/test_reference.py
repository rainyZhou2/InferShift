"""Local tests only. No live Kubernetes context or real inference endpoint is used."""
from pathlib import Path
import sys
import json
import io
import unittest
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.parse import parse_qs
import threading
import subprocess
import ssl
import os
import shutil
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/"deploy/observer"),str(ROOT/"tools")]
import observer,render,fleet,screen,check_transfer


def load(path):
    return json.loads((ROOT/path).read_text())


def query(conf, expr, ts):
    val=ts-3 if "timestamp(" in expr else 1 if "up{" in expr else 0.4 if "max by" in expr else 30
    return {str(i):val for i in range(conf["expected"])}


def config():
    return load("examples/fleet/b.json")


def event(ts=1000):
    return observer.observe(config(),ts,query)


class Screen(unittest.TestCase):
    def setUp(self):
        self.d=load("examples/cold.json")

    def test_example(self):
        self.assertEqual(screen.solve(self.d),load("examples/screen-result.json"))
        self.assertEqual(screen.solve(self.d)["admitted_candidate_rps"],70)
        self.assertFalse(screen.solve(self.d)["executable"])

    def test_link(self):
        self.d["shared_remaining_Bps"]//=2
        self.assertEqual(screen.solve(self.d)["admitted_candidate_rps"],35)

    def test_cold(self):
        self.d["destinations"][0]["hit_floor"]="0"
        self.assertEqual(screen.solve(self.d)["admitted_candidate_rps"],64)

    def test_duplicate(self):
        self.d["destinations"].append(self.d["destinations"][0])
        with self.assertRaises(ValueError):
            screen.solve(self.d)

    def test_invalid(self):
        for hit in ["-1","1.1","NaN","inf",True]:
            self.d["destinations"][0]["hit_floor"]=hit
            with self.assertRaises(ValueError):
                screen.solve(self.d)

    def test_shared_order(self):
        self.d["destinations"][0]["wire_bytes_per_attempt"]=24000000
        r=screen.solve(self.d)
        self.assertEqual(r["pools"]["chat-c"]["candidate_rps"],40)
        self.assertEqual(r["admitted_candidate_rps"],55)

    def test_zero_budget(self):
        self.d["shared_remaining_Bps"]=0
        self.assertEqual(screen.solve(self.d)["unassigned_rps"],100)

    def test_invariants(self):
        for link in range(0,2000000000,23570023):
            self.d["shared_remaining_Bps"]=link
            r=screen.solve(self.d)
            self.assertEqual(r["admitted_candidate_rps"]+r["unassigned_rps"],100)
            self.assertLessEqual(r["admitted_candidate_rps"]*15000000,link)


class Observation(unittest.TestCase):
    def test_observed(self):
        e=event()
        self.assertEqual(e["prompt_reported_tps"],240)
        self.assertEqual(e["status"],"OBSERVED")

    def test_engines(self):
        for name in ["a","b","c"]:
            c=observer.settings(load("examples/fleet/"+name+".json"))
            self.assertIn(observer.METRICS[c["engine"]],observer.queries(c)["cache"])

    def test_missing_down_stale(self):
        for match,bad in [("timestamp(",10),("min by(instance)(up",0),("max by",2)]:
            def fake(c,q,t):
                row=query(c,q,t)
                if match in q:row["0"]=bad
                return row
            self.assertEqual(observer.observe(config(),1000,fake)["status"],"UNKNOWN")
        self.assertEqual(observer.observe(config(),1000,lambda *_:{})["status"],"UNKNOWN")

    def test_partial_and_nan(self):
        for obj in [{"status":"success","warnings":["partial"]},
                    {"status":"success","data":{"resultType":"vector","result":[
                    {"metric":{"instance":"0"},"value":[1000,"NaN"]}]}}]:
            with self.assertRaises(ValueError): observer.unpack(obj)

    def test_reject_untrusted_config(self):
        for k,v in [("job",'x"}'),("prometheus","http://localhost"),("expected",0)]:
            with self.assertRaises(ValueError):observer.settings({**config(),k:v})

    def test_quorum(self):
        e=json.dumps(event())
        read=lambda logs:fleet.select("idc-b","chat-b",logs,1010)
        self.assertEqual(read({"p":e+"\n"+e}),{})
        self.assertIn(1000,read({"p":e,"q":e,"r":"invalid"}))
        self.assertFalse(read({"p":e,"q":json.dumps(event(970))}))

    def test_fleet(self):
        self.assertEqual(fleet.merge([{1000:event()},{970:event(970)}],1010)["status"],"UNKNOWN")
        self.assertEqual(fleet.merge([{1000:event()}],1070)["status"],"UNKNOWN")
        self.assertEqual(fleet.merge([{1000:event()}],1010)["status"],"OBSERVED")

    def test_no_writes(self):
        def stub(ctx,*args):
            self.assertIn(args[0],["get","logs"])
            if args[0]=="logs": return json.dumps(event())
            return json.dumps({"items":[{"status":{"phase":"Running"},"metadata":{"uid":i,"name":"pod"+str(i)}} for i in range(3)]})
        with patch.object(fleet,"kube",side_effect=stub):
            self.assertEqual(fleet.read(("b","idc-b","chat-b"),1010)[1000],event())

    def test_three_sites_one_observer_lost(self):
        rounds=[]
        for site in "abc":
            c=load("examples/fleet/"+site+".json")
            data=json.dumps(observer.observe(c,1000,query))
            rows=fleet.select(c["cluster"],c["pool"],{"1":data,"2":data,"3":""},1009)
            rounds.append(rows)
        merged=fleet.merge(rounds,1010)
        self.assertEqual([r["cluster"] for r in merged["observations"]],["idc-a","idc-b","idc-c"])
        rounds[0]={}
        self.assertEqual(fleet.merge(rounds,1010)["status"],"UNKNOWN")

    def test_secret_not_in_configmap(self):
        with self.assertRaises(ValueError):
            render.render({**config(),"token":"not-allowed"},"python")

    def test_render(self):
        for site in "abc":
            cm,net,pdb,role,dep=render.render(load("examples/fleet/"+site+".json"),"python:3.12-slim")["items"]
            self.assertEqual(net["spec"]["ingress"],[])
            self.assertTrue(cm["immutable"])
            self.assertEqual(pdb["spec"]["minAvailable"],2)
            self.assertEqual(dep["spec"]["replicas"],3)
            pod=dep["spec"]["template"]["spec"]
            self.assertFalse(pod["automountServiceAccountToken"])
            self.assertEqual(pod["topologySpreadConstraints"][0]["minDomains"],3)
            self.assertEqual(pod["volumes"][0]["configMap"]["name"],cm["metadata"]["name"])
            self.assertTrue(all(set(r["verbs"])<=set(["get","list"]) for r in role["rules"]))

    def test_wide_egress_rejected(self):
        with self.assertRaises(ValueError):
            render.render({**config(),"prometheus_cidr":"0.0.0.0/0"},"python")

    def test_guard(self):
        self.assertTrue(check_transfer.check()["terminal_reachable"])
        self.assertFalse(check_transfer.check()["violation"])
        self.assertEqual(check_transfer.check(True)["exposure"],140)

    @unittest.skipUnless(shutil.which("openssl"),"requires openssl")
    def test_local_tls(self):
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*args): pass
            def do_POST(self):
                if self.path!="/api/v1/query" or self.headers.get("Authorization")!="Bearer local-test":
                    self.send_error(403)
                    return
                d=parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
                ts=int(d["time"][0])
                vec=query(config(),d["query"][0],ts)
                body={"status":"success","data":{"resultType":"vector","result":[
                    {"metric":{"instance":k},"value":[ts,str(v)]} for k,v in vec.items()]}}
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps(body).encode())
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ,{"CREDENTIAL_DIR":folder}):
            p=Path(folder)
            subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1","-subj","/CN=localhost",
                "-addext","subjectAltName=IP:127.0.0.1","-keyout",str(p/"key"),"-out",str(p/"ca.crt")],
                check=True,capture_output=True)
            ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(p/"ca.crt",p/"key")
            with ThreadingHTTPServer(("127.0.0.1",0),Handler) as server:
                server.socket=ctx.wrap_socket(server.socket,server_side=True)
                th=threading.Thread(target=server.serve_forever,daemon=True)
                th.start()
                try:
                    c={**config(),"prometheus":"https://127.0.0.1:"+str(server.server_port)}
                    (p/"token").write_text("local-test")
                    self.assertEqual(observer.observe(c,1000),event())
                    (p/"token").write_text("wrong")
                    self.assertEqual(observer.observe(c,1000)["status"],"UNKNOWN")
                    stream = io.BytesIO(b"unavailable")
                    failure = HTTPError(c["prometheus"], 503, "unavailable", {}, stream)
                    with patch("urllib.request.OpenerDirector.open", side_effect=failure):
                        with self.assertRaises(HTTPError):
                            observer.execute(c, "up", 1000)
                    self.assertTrue(stream.closed)
                finally:
                    server.shutdown()
                    th.join()


class Contracts(unittest.TestCase):
    def test_schemas(self):
        try:
            import jsonschema,yaml
        except ImportError:
            self.skipTest("requires jsonschema and PyYAML")
        api=yaml.safe_load((ROOT/"contracts/openapi.yaml").read_text())
        for p in (ROOT/"contracts").glob("*.schema.json"):
            d=json.loads(p.read_text())
            jsonschema.Draft202012Validator.check_schema(d)
            if d["title"].title() in api["components"]["schemas"]:
                self.assertEqual({k:v for k,v in d.items() if k not in ("$schema","title")},api["components"]["schemas"][d["title"].title()])
        cases=[("screen",load("examples/cold.json")),("observation",event()),
               ("observation",observer.observe(config(),1000,lambda *_:{}))]
        for k in ("evaluation","decision","unknown"):
            cases.append(("decision" if k=="unknown" else k,load("examples/"+k+".json")))
        for k,v in cases:
            jsonschema.validate(v,load("contracts/"+k+".schema.json"),format_checker=jsonschema.FormatChecker())
        for st in load("examples/decision.json")["steps"]:
            self.assertEqual(sum(l["incrementRps"] for l in st["limits"])+st["unassignedRps"],100)
        with self.assertRaises(jsonschema.ValidationError):
            jsonschema.validate({**load("examples/decision.json"),"verdict":"UNKNOWN"},load("contracts/decision.schema.json"))


if __name__=="__main__":
    unittest.main()
