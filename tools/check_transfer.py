"""Bounded exploration of a single resource transfer. No external services."""
from collections import deque
from typing import NamedTuple
import json


class State(NamedTuple):
    old: int = 60
    new: int = 40
    fence: bool = False
    drained: bool = False
    ack: bool = False
    sent: bool = False
    lost: bool = False


def moves(s, unsafe):
    if not s.sent:
        yield "send-reduce",s._replace(sent=True)
    if s.sent and not s.fence:
        yield "apply-reduce",s._replace(old=20,fence=True)
    if not s.fence:
        yield "old-replay",s._replace(old=60)
    if s.fence and not s.drained:
        yield "old-drained",s._replace(drained=True)
    if s.drained and not s.ack:
        yield "durable-readback",s._replace(ack=True)
    if s.sent and not s.lost:
        yield "ack-timeout",s._replace(lost=True)
    if s.ack or (unsafe and s.lost):
        yield "raise-new",s._replace(new=80)


def check(unsafe=False):
    q=deque([(State(),[])])
    visited=set()
    while q:
        s,path=q.popleft()
        if s in visited:
            continue
        visited.add(s)
        exposure=(s.old if s.drained else 60)+s.new
        if exposure>100:
            return {"violation":True,"exposure":exposure,"steps":path}
        for op,nxt in moves(s,unsafe):
            q.append((nxt,path+[op]))
    return {"violation":False,"states":len(visited),
            "terminal_reachable":any(s.new==80 for s in visited)}


if __name__=="__main__":
    print(json.dumps({"guarded":check(),"timeout_releases":check(True)},indent=2))
