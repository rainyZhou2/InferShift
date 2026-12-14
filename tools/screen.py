"""Small integer feasibility screen for one traffic class. No network or write mode."""
from fractions import Fraction as F
from pathlib import Path
import json
import re
import sys


def require(cond):
    if not cond:
        raise ValueError("invalid or unsupported screen input")


def integer(d,k,minimum=0):
    v=d[k]
    require(type(v) is int and minimum<=v<=10**18)
    return v


def ratio(s,lo,hi):
    require(type(s) is str and re.fullmatch(r"(0|[1-9]\d?)(\.\d{1,6})?",s))
    v=F(s)
    require(lo<=v<=hi)
    return v


def solve(d):
    require(set(d)==set("kind basis lost_rps input_tokens output_tokens attempt_factor shared_remaining_Bps destinations".split()))
    require(d["kind"]=="Screen/v1" and d["basis"] in ("synthetic","measured-profile"))
    lost=integer(d,"lost_rps",1)
    x=integer(d,"input_tokens",1)
    y=integer(d,"output_tokens",1)
    amp=ratio(d["attempt_factor"],1,10)
    link=F(integer(d,"shared_remaining_Bps"))
    sites=d["destinations"]
    require(type(sites) is list and 1<=len(sites)<=256)
    caps={}
    for s in sites:
        require(set(s)==set("pool hit_floor prefill_tps decode_tps kv_free_bytes kv_byte_seconds_per_attempt wire_bytes_per_attempt".split()))
        name=s["pool"]
        require(type(name) is str and re.fullmatch("[a-z0-9][a-z0-9-]{0,62}",name) and name not in caps)
        miss=1-ratio(s["hit_floor"],0,1)
        pre=integer(s,"prefill_tps")
        cap={"decode":integer(s,"decode_tps")//(amp*y),
             "kv_mean":integer(s,"kv_free_bytes")//(amp*integer(s,"kv_byte_seconds_per_attempt",1))}
        if miss:
            cap["prefill"]=pre//(amp*x*miss)
        wire=amp*integer(s,"wire_bytes_per_attempt",1)
        caps[name]=(min(cap.values()),cap,wire)
    remaining=lost
    out={}
    for name,(limit,parts,wire) in sorted(caps.items(),key=lambda item:(item[1][2],item[0])):
        count=min(remaining,limit,link//wire)
        remaining-=count
        link-=count*wire
        out[name]={"upper_rps":limit,"limits":parts,"candidate_rps":count}
    return {"status":"SCREEN_ONLY","executable":False,"basis":d["basis"],"pools":out,
            "admitted_candidate_rps":lost-remaining,"unassigned_rps":remaining,
            "shared_remaining_Bps_floor":int(link)}


if __name__=="__main__":
    try:
        print(json.dumps(solve(json.loads(Path(sys.argv[1]).read_text())),indent=2))
    except (IndexError,KeyError,ValueError,TypeError,OSError) as e:
        print(json.dumps({"status":"UNKNOWN","reason":type(e).__name__,"executable":False}))
        sys.exit(2)
