from workers.telemetry import ID, check, number


def prepared(value, digest):
    route = value["route"]
    check(isinstance(route, str) and len(route.split("/")) == 3 and all(ID.fullmatch(k) for k in route.split("/")))
    check(number(value["watermark"]) and all(number(value[k]) and value[k] == 0 for k in ("queued","retrying","inFlight","kv")))
    known = set()
    for item in value["executions"]:
        check(item["terminal"] is True and item["released"] is True)
        check(ID.fullmatch(item["id"]) and item["id"] not in known)
        known.add(item["id"])
    return dict(Plan=value["plan"], GrantID=value["grant"], Route=route, SourceDigest=digest,
                Watermark=value["watermark"], Queued=0, Retrying=0, InFlight=0, KV=0), sorted(known)


def page(proof, known, fetch):
    current = fetch("/internal/pending", {"Route": proof["Route"]})
    check(all(proof[k] == current[k] for k in ("Route","Plan","GrantID")))
    check(number(current["Since"]) and proof["Watermark"] > current["Since"])
    tickets = current["Tickets"]
    active = current.get("Active", len(tickets))
    check(number(active) and type(tickets) is list and min(active,48) == len(tickets) == len(set(tickets)))
    check(active <= len(known) and set(tickets).issubset(known))
    return dict(proof, Terminal=sorted(tickets)) if tickets else proof


def reconcile(proof, ids, send):
    known = set(ids)
    for _ in range((len(ids)+47)//48 + 1):
        body = page(proof, known, send)
        receipt = send("/internal/drain", body)
        if not body.get("Terminal"):
            return receipt
        known.difference_update(body["Terminal"])
    raise ValueError("unconfirmed-drain")
