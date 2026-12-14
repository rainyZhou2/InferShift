"""Read-only cluster sampler. Requires Python 3.11+ and a scoped Prometheus reader."""
import concurrent.futures as cf
import json
import math
import os
from pathlib import Path
import random
import re
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request

METRICS = {"vllm": "vllm:kv_cache_usage_perc", "sglang": "sglang:token_usage"}
LABEL = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}")


def settings(conf):
    for key in ("cluster", "pool", "job"):
        if not LABEL.fullmatch(conf[key]):
            raise ValueError(key)
    if conf["engine"] not in METRICS:
        raise ValueError("engine")
    uri = urllib.parse.urlsplit(conf["prometheus"])
    if uri.scheme != "https" or not uri.hostname or uri.username is not None or uri.query or uri.fragment:
        raise ValueError("prometheus")
    if type(conf["expected"]) is not int or not 1 <= conf["expected"] <= 10000:
        raise ValueError("expected")
    return conf


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def execute(conf, expr, ts):
    root = Path(os.environ.get("CREDENTIAL_DIR", "/credentials"))
    ctx = ssl.create_default_context(cafile=str(root / "ca.crt"))
    op = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect(),
                                     urllib.request.HTTPSHandler(context=ctx))
    url = conf["prometheus"].rstrip("/") + "/api/v1/query"
    params = urllib.parse.urlencode({"query": expr, "time": ts, "timeout": "4s"})
    auth = (root / "token").read_text().strip()
    if not auth:
        raise ValueError("missing token")
    req = urllib.request.Request(url, params.encode(), {"Authorization": "Bearer " + auth})
    try:
        with op.open(req, timeout=6) as result:
            buf = result.read(4_194_305)
    except urllib.error.HTTPError as error:
        error.close()
        raise
    if len(buf) > 4_194_304:
        raise ValueError("size")
    return unpack(json.loads(buf))


def unpack(obj):
    if obj.get("status") != "success" or obj.get("warnings") or obj.get("infos"):
        raise ValueError("incomplete query")
    data = obj["data"]
    if data["resultType"] != "vector":
        raise ValueError("vector")
    out = {}
    for row in data["result"]:
        k = row["metric"]["instance"]
        v = float(row["value"][1])
        if not k or k in out or not math.isfinite(v):
            raise ValueError("invalid sample")
        out[k] = v
    return out


def queries(c):
    tag = '{job="%s",inference_pool="%s"}' % (c["job"], c["pool"])
    exprs = {}
    for key, name in [("up","up"), ("cache",METRICS[c["engine"]]),
                      ("prompt",c["engine"]+":prompt_tokens_total"),
                      ("generation",c["engine"]+":generation_tokens_total")]:
        m = name + tag
        exprs[key+"_ts"] = "min by(instance)(timestamp("+m+"))"
        if key in ("prompt", "generation"):
            exprs[key] = "sum by(instance)(rate("+m+"[2m]))"
        else:
            exprs[key] = ("min" if key == "up" else "max")+" by(instance)("+m+")"
    return exprs


def sample(conf, ts, query=execute):
    with cf.ThreadPoolExecutor(4) as pool:
        jobs = {k:pool.submit(query, conf, q, ts) for k,q in queries(conf).items()}
        data = {k:job.result() for k,job in jobs.items()}
    keys = set(data["up"])
    if len(keys) != conf["expected"] or any(set(x) != keys for x in data.values()):
        raise ValueError("coverage")
    if any(x != 1 for x in data["up"].values()):
        raise ValueError("down")
    stamps = [v for k,row in data.items() if k.endswith("_ts") for v in row.values()]
    if min(stamps) < ts-45 or max(stamps) > ts+2:
        raise ValueError("stale")
    if not all(0 <= v <= 1 for v in data["cache"].values()):
        raise ValueError("cache units")
    totals = [math.fsum(data[k].values()) for k in ("prompt", "generation")]
    if any(v < 0 or not math.isfinite(v) for v in totals):
        raise ValueError("counter")
    return {"targets":len(keys), "oldest":min(stamps), "max_cache_ratio":max(data["cache"].values()),
            "prompt_reported_tps":round(totals[0],3), "generation_reported_tps":round(totals[1],3)}


def observe(c, ts, query=execute):
    event = {k:c[k] for k in ("cluster","pool","engine")}
    event.update(kind="Observation/v1", evaluated_at=ts, mode="ObserveOnly")
    try:
        event.update(sample(c, ts, query), status="OBSERVED")
    except Exception as e:
        event.update(status="UNKNOWN", error=type(e).__name__)
    return event


def main():
    conf = settings(json.loads(Path(os.getenv("CONFIG", "/app/config.json")).read_text()))
    while True:
        now = time.time()
        ts = int(now//30)*30 - 5
        print(json.dumps(observe(conf, ts), allow_nan=False), flush=True)
        Path("/tmp/tick").touch()
        time.sleep(max(1, ts+35+random.uniform(0.2,3)-time.time()))


if __name__ == "__main__":
    main()
