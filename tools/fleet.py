"""Read matching observation windows from multiple Kubernetes contexts. No write verbs."""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import json
import math
import subprocess
import time

NS = "infershift-observe"


def kube(context, *args):
    cmd = ["kubectl", "--context="+context, "--namespace="+NS, "--request-timeout=6s", *args]
    return subprocess.run(cmd, capture_output=True, check=True, timeout=9, text=True).stdout


def select(cluster, pool, streams, now):
    votes = defaultdict(set)
    for uid, lines in streams.items():
        for line in lines.splitlines():
            try:
                o = json.loads(line)
                if o["kind"] != "Observation/v1" or o["status"] != "OBSERVED" or o["mode"]!="ObserveOnly":
                    continue
                if o["cluster"] != cluster or o["pool"] != pool or o["engine"] not in ("vllm","sglang"):
                    continue
                t = o["evaluated_at"]
                if not (0 <= now-t <= 65 and -2 <= t-o["oldest"] <= 45 and now-o["oldest"] <= 90):
                    continue
                if not (type(o["targets"]) is int and o["targets"] > 0 and 0<=o["max_cache_ratio"]<=1):
                    continue
                if not all(math.isfinite(o[k]) and o[k]>=0 for k in ("prompt_reported_tps","generation_reported_tps")):
                    continue
                votes[(t,json.dumps(o,sort_keys=True,allow_nan=False))].add(uid)
            except (ValueError,TypeError,KeyError):
                continue
    return {t:json.loads(v) for (t,v),uids in votes.items() if len(uids)>=2}


def read(site, now):
    try:
        context,cluster,pool = site
        obj=json.loads(kube(context,"get","pods","-l","app.kubernetes.io/name=infershift-observer","-o","json"))
        pods = [p["metadata"] for p in obj["items"] if not p["metadata"].get("deletionTimestamp")
                and p["status"]["phase"]=="Running"]
        if len(pods) > 3:
            return {}
        streams={}
        for meta in pods:
            try:
                streams[meta["uid"]] = kube(context,"logs",meta["name"],"-c","observer","--tail=4","--limit-bytes=16384")
            except (OSError,subprocess.SubprocessError):
                pass
        return select(cluster,pool,streams,now)
    except (OSError,subprocess.SubprocessError,ValueError,KeyError,TypeError):
        return {}


def merge(rows,now):
    shared = set.intersection(*(set(r) for r in rows)) if rows else set()
    valid = [t for t in shared if 0<=now-t<=65 and all(now-r[t]["oldest"]<=90 for r in rows)]
    if not valid:
        return {"status":"UNKNOWN","mode":"ObserveOnly","reason":"NO_FRESH_COMMON_WINDOW"}
    ts=max(valid)
    return {"status":"OBSERVED","mode":"ObserveOnly","observations":[r[ts] for r in rows]}


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--site", action="append",nargs=3,metavar=("CONTEXT","CLUSTER","POOL"),required=True)
    args=p.parse_args()
    if len({s[1] for s in args.site})!=len(args.site) or len({s[0] for s in args.site})!=len(args.site):
        p.error("use one unique cluster and context per site")
    now=time.time()
    with ThreadPoolExecutor(8) as ex:
        result=merge(list(ex.map(lambda s:read(s,now),args.site)),time.time())
    print(json.dumps(result,indent=2,allow_nan=False))
    raise SystemExit(0 if result["status"]=="OBSERVED" else 2)
