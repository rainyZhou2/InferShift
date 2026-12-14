from collections import Counter
import hashlib
import json
from pathlib import Path
import re

if __package__:
    from . import restore, partitions
    from .recovery_store import LAYOUT, loads, records, revision
else:
    import restore, partitions
    from recovery_store import LAYOUT, loads, records, revision


def digest(value):
    if not isinstance(value, bytes):
        value = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                           allow_nan=False).encode()
    return "sha256:" + hashlib.sha256(value).hexdigest()


def checked_digest(value):
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", value):
        raise ValueError("expected SHA-256 digest")
    return value


def identifier(value):
    if not re.fullmatch("[a-z0-9][a-z0-9-]{0,62}", value):
        raise ValueError("invalid identifier")
    return value


def number(value, minimum=0):
    if type(value) is not int or not minimum <= value < 2**53:
        raise ValueError("invalid counter")
    return value


def _flag(value):
    if type(value) is not bool:
        raise ValueError("expected boolean")
    return value


def _path(key):
    parts = key.split("/")
    if len(parts) != 3:
        raise ValueError("invalid route or plan path")
    return "/".join(map(identifier, parts))


def _grant(payload):
    limit, = payload["limits"]
    route = _path("/".join((limit["ingress"], limit["pool"], limit["trafficClass"])))
    if limit["ingress"] != payload["audience"]:
        raise ValueError("wrong grant audience")
    order = [number(payload[k], 1) for k in ("trustGeneration", "ownerEpoch", "grantSeq")]
    return route, dict(order=order, key_id=identifier(payload["keyId"]),
                       grant=identifier(payload["grantId"]), plan=checked_digest(payload["planDigest"]),
                       rps=number(limit["incrementRps"]),
                       digest=digest({k: v for k, v in payload.items() if k != "signature"}))


class _Commands:
    def __init__(self, issues):
        self.issues = issues
        self.routes, self.orders, self.owners = {}, {}, {}
        self.expected, self.intents, self.signed = {}, {}, {}
        self.signatures = {}
        self.groups, self.required = {}, {}
        self.leased = set()
        self.key_ids = set()

    def remember(self, payload):
        route, grant = _grant(payload)
        self.key_ids.add(grant["key_id"])
        order = route, tuple(grant["order"])
        if self.orders.setdefault(order, grant["digest"]) != grant["digest"]:
            self.issues.add("control-order-conflict")
        previous = self.routes.get(route)
        if not previous or (previous["order"], previous["digest"]) < (grant["order"], grant["digest"]):
            self.routes[route] = grant
        return route, grant

    def outbox(self, section, key, value):
        batch = section in {"atomic-intents", "signed-set"}
        commands = value if batch else [value]
        if not isinstance(commands, list) or not 1 <= len(commands) <= 4096:
            raise ValueError("invalid command set")
        if batch:
            plan, _, ident = key.rpartition("/")
            _path(plan)
            if section == "atomic-intents":
                self.groups[key] = digest(commands)
        else:
            ident = key
        if identifier(ident) != commands[0]["grantId"]:
            self.issues.add("intent-id-mismatch")
        target = self.signed if section in {"signed", "signed-set"} else self.intents
        seen = set()
        for cmd in commands:
            route, grant = self.remember(cmd)
            if route in seen or target.setdefault(grant["grant"], grant["digest"]) != grant["digest"]:
                self.issues.add("conflicting-command")
            if target is self.signed:
                signed = digest(cmd)
                if not cmd.get("signature") or self.signatures.setdefault(grant["grant"], signed) != signed:
                    self.issues.add("signed-command-conflict")
            seen.add(route)

    def plan(self, key, plan, managed, decision, resources, limits):
        commands = plan.get("Commands") or []
        if not commands:
            return
        atomic = _flag(plan.get("Request", {}).get("atomicShards", False))
        if atomic:
            self.required[key + "/" + commands[0]["grantId"]] = digest(commands)
        domain, _, ident = key.rpartition("/")
        if limits and len(commands) != len(limits):
            self.issues.add("incomplete-command-set")
        for index, cmd in enumerate(commands):
            route, grant = self.remember(cmd)
            if index < len(limits) and any(limits[index][k] != cmd["limits"][0][k]
                                          for k in ("ingress", "pool", "trafficClass")):
                self.issues.add("command-route-mismatch")
            if ((decision and grant["plan"] != decision)
                    or cmd.get("resourceSetDigest", resources) != resources):
                self.issues.add("command-binding-mismatch")
            if not atomic and "ID" in plan:
                self.expected[grant["grant"]] = grant["digest"]
            if not plan["Reserved"]:
                continue
            if cmd.get("leaseUntil") and plan["State"] in ("VERIFYING", "COMMITTED"):
                self.leased.add(key)
            if route in self.owners:
                self.issues.add("overlapping-ownership")
            self.owners[route] = key, grant["digest"]
            if plan.get("Policy", {}).get("Regional"):
                owner_key = domain + "/" + cmd["audience"] + "/0"
                if managed.setdefault(owner_key, ident) != ident:
                    self.issues.add("managed-owner-mismatch")

    def check(self, fences, groups):
        if any(self.groups.get(k) != v for k, v in self.required.items()):
            self.issues.add("atomic-intent-mismatch")
        for expected in (self.signed, self.expected):
            if any(self.intents.get(k) != v for k, v in expected.items()):
                self.issues.add("intent-mismatch")
        for route in set(self.routes) | set(fences):
            grant, fence = self.routes.get(route), fences.get(route)
            if not grant or not fence or fence["order"] != grant["order"][1:]:
                self.issues.add("fence-mismatch")
                continue
            if grant["grant"] in self.signatures:
                grant["signed_digest"] = self.signatures[grant["grant"]]
            owner, payload = self.owners.get(route, ("", None))
            if fence["owner"] != owner or owner and payload != grant["digest"]:
                self.issues.add("owner-mismatch")
            if owner in self.leased:
                if owner not in groups:
                    self.issues.add("missing-activation")
                else:
                    grant["group"] = groups[owner]


def _project_usage(key, plan, usage):
    # A zero grant stops admission. The original step remains charged until release.
    domain = key.rpartition("/")[0] + "/"
    steps = plan["Decision"]["steps"]
    if not steps or not steps[0]["limits"]:
        raise ValueError("missing charged step")
    for limit in steps[0]["limits"]:
        usage[domain, "RPS"] += number(limit["incrementRps"], 1) + number(limit["retryRps"])
        usage[domain, "InFlight"] += number(limit["maxInFlight"], 1)


def _router_watermarks(plans, routing, groups):
    marks = {}
    for key, (decision, targets, atomic) in plans.items():
        mark = {"plan": decision}
        if atomic:
            mark["group"] = groups.get(key, "")
        domain = key.rpartition("/")[0] + "/"
        policy = routing.get(domain)
        if policy and all(k in policy and k in targets for k in ("TTFTms", "TPOTms")):
            # The router binds the stricter of routing and approved plan limits.
            effective = dict(policy)
            for k in ("TTFTms", "TPOTms"):
                effective[k] = min(number(policy[k], 1), number(targets[k], 1))
            mark["policy_digest"] = digest(effective)
        marks[key] = mark
    return marks


class _Projections:
    """Check the control store's compact regional views before trusting their watermarks."""

    def __init__(self, issues):
        self.issues = issues
        self.expected, self.states, self.indexes, self.buckets = {}, {}, {}, {}
        self.groups, self.activations = {}, {}
        self.trust = 0

    def plan(self, key, plan, mod, binding, limits):
        if not plan.get("Request", {}).get("atomicShards") or len(limits) <= 64:
            return
        commands = plan.get("Commands") or []
        trust = 0
        if (plan["Applied"] > 0 and len(commands) == len(limits)
                and all(cmd["limits"] == [limit] for cmd, limit in zip(commands, limits))):
            trust = commands[0]["trustGeneration"]
        state = (mod, plan["Version"], plan["State"], plan["Reserved"], plan["QuotaTracked"], trust)
        self.expected[key] = (binding, state, {limit["ingress"] for limit in limits})

    def read(self, section, key, v, mod):
        if section == "regional-routes":
            plan, _, bucket = key.rpartition("/")
            rows = self.buckets.setdefault(_path(plan), {})
            for ingress, cell in v.items():
                expected = hashlib.sha256(identifier(ingress).encode()).digest()[0] % 16
                if str(expected) != bucket or ingress in rows:
                    self.issues.add("regional-bucket-mismatch")
                rows[ingress] = mod, digest(cell)
        elif section == "regional-index":
            self.indexes[_path(key)] = (v["Plan"], v["Resources"], v["Atomic"]), mod, v["Digests"]
        elif section == "regional-state":
            self.trust = max(self.trust, number(v["Trust"]))
            state = (mod, number(v["Version"], 1), v["State"], _flag(v["Reserved"]),
                     _flag(v["QuotaTracked"]), v["Trust"])
            self.states[_path(key)] = (v["Plan"], v["Resources"], v["Atomic"]), state
        elif section == "regional-group":
            self.groups[_path(key)] = mod, checked_digest(v)
        elif section == "activation":
            self.activations[_path(key)] = mod, digest(v)

    def check(self):
        if not self.expected.keys() == self.states.keys() == self.indexes.keys() == self.buckets.keys():
            self.issues.add("incomplete-regional-projection")
        for key, (binding, state, ingresses) in self.expected.items():
            if not state[0] or (binding, state) != self.states.get(key):
                self.issues.add("regional-state-mismatch")
            actual, mod, digests = self.indexes.get(key, (None, 0, {}))
            expected = {site: (mod, stamp) for site, stamp in digests.items()}
            if not mod or actual != binding or digests.keys() != ingresses or expected != self.buckets.get(key):
                self.issues.add("regional-index-mismatch")
        expected_groups = {k: v for k, v in self.activations.items() if k in self.expected}
        if self.groups != expected_groups or any(not rev for rev, _ in self.groups.values()):
            self.issues.add("regional-group-mismatch")
        return {k: stamp for k, (_, stamp) in self.activations.items()}


def _control(records):
    fences, versions, routing = {}, {}, {}
    reserved, indexed, issues = set(), set(), set()
    expected, ledger, quota, usage = Counter(), Counter(), Counter(), Counter()
    manifests, balances, transfers, batches = {}, {}, {}, {}
    managed, owners, plans, permits, live = {}, {}, {}, {}, {}
    commands = _Commands(issues)
    projections = _Projections(issues)
    for _, path, value, mod in records:
        section, _, key = path.partition("/")
        if section == "plans":
            _path(key)
            versions[key] = number(value["Version"], 1)
            if value.get("Domain", "") + value.get("ID", "") not in ("", key):
                issues.add("plan-id-mismatch")
            if _flag(value["Reserved"]):
                reserved.add(key)
                if not value.get("Charges") or not value.get("Commands"):
                    issues.add("incomplete-reservation")
                for resource, amount in (value.get("Charges") or {}).items():
                    expected[resource] += number(amount, 1)
                if "QuotaTracked" in value:
                    if _flag(value["QuotaTracked"]):
                        _project_usage(key, value, quota)
                    else:
                        issues.add("missing-project-quota")
            elif value["State"] in {"HOLD", "APPLYING", "RESERVED", "VERIFYING", "COMMITTED", "COMPENSATING"}:
                issues.add("untracked-plan")
            decision = value.get("Decision", {})
            steps = decision.get("steps")
            limits = steps[0]["limits"] if steps else []
            plan = digest(decision) if decision else None
            resources = digest(value.get("Charges"))
            atomic = decision.get("atomicDigest", "")
            commands.plan(key, value, managed, plan, resources, limits)
            projections.plan(key, value, mod, (plan, resources, atomic), limits)
            if plan and value.get("Commands"):
                policy = value.get("Policy", {})
                targets = {k: policy[k] for k in ("TTFTms", "TPOTms") if k in policy}
                plans[key] = plan, targets, atomic
                if atomic and value["State"] in ("VERIFYING", "COMMITTED"):
                    live[key] = (plan, resources, checked_digest(atomic), value["Commands"][0]["trustGeneration"])
        elif section in {"intents", "signed", "signed-set", "atomic-intents"}:
            commands.outbox(section, key, value)
        elif section in {"activation", "regional-group", "regional-index", "regional-routes", "regional-state"}:
            projections.read(section, key, value, mod)
        elif section == "atomic-live":
            permits[_path(key)] = value
        elif section == "managed" and key.endswith("/0"):
            _path(key[:-2])
            owners[key] = identifier(value)
        elif section == "fences":
            fences[_path(key)] = dict(owner=_path(value["Owner"]) if value["Owner"] != "" else "",
                                      order=[number(value["Epoch"], 1), number(value["Seq"], 1)])
        elif section == "reserved":
            indexed.add(_path(key))
            if value["ID"] != key.rpartition("/")[2]:
                issues.add("reservation-index-mismatch")
        elif section == "used":
            for field in ("RPS", "InFlight"):
                usage[key, field] = number(value[field])
        elif section == "ledger":
            if number(value["Used"]):
                ledger[key] = value["Used"]
                if "Ceiling" in value and value["Used"] > number(value["Ceiling"]):
                    issues.add("ledger-overdraft")
            if value.get("Partition") or value.get("Share"):
                balances[key] = value
        elif section == "escrow":
            kind, _, label = key.partition("/")
            target = {"manifest": manifests, "transfer": transfers, "batch": batches}.get(kind)
            if target is None or not label:
                issues.add("unknown-escrow-record")
            else:
                target[label] = value
        elif section == "routing" and key.startswith("policy/"):
            routing[key[len("policy/"):]] = value
    if reserved != indexed:
        issues.add("reservation-index-mismatch")
    if managed != owners:
        issues.add("managed-owner-mismatch")
    if ledger != expected:
        issues.add("ledger-mismatch")
    if quota != usage:
        issues.add("project-quota-mismatch")
    groups = projections.check()
    commands.check(fences, groups)
    observed_trust = projections.trust
    if set(live) != set(permits):
        issues.add("atomic-permit-mismatch")
    for key, permit in permits.items():
        observed_trust = max(observed_trust, number(permit["Trust"], 1))
        if (permit["Group"] != groups.get(key)
                or (permit["Plan"], permit["Resources"], permit["Atomic"], permit["Trust"]) != live.get(key)):
            issues.add("atomic-permit-mismatch")
    shares = partitions.local_state(manifests, balances, transfers, batches, issues)
    return dict(partitions=shares, routes=commands.routes, fences=fences, reserved=sorted(reserved),
                versions=versions, policies={d: number(p["Version"], 1) for d, p in routing.items()},
                marks=_router_watermarks(plans, routing, groups), key_ids=sorted(commands.key_ids),
                observed_trust=observed_trust, issues=sorted(issues))


def _resolution(site, key, trace, row, proofs, terminals):
    original, review, proof = row["Original"], row["Review"], row["Proof"]
    ident = identifier(original["RequestID"])
    route = _path("/".join([site, original["Pool"], original["Class"]]))
    plan = checked_digest(original["Plan"])
    if (key.split("/")[-1] != ident or review["RequestID"] != ident or not row["Reviewer"]
            or original["State"] not in ("STARTING", "HOLD") or digest(original) != review["TraceDigest"]
            or review["Outcome"] not in ("TERMINATED", "NOT_EXECUTED")
            or trace != dict(original, State="RECONCILED", Reason=review["Outcome"])
            or proof["RequestID"] != ident or proof["Plan"] != plan or proof["Route"] != route):
        raise ValueError("invalid resolution review")
    checked_digest(review["Engine"])
    checked_digest(review["KV"])
    drain = proofs[proof["Drain"]]
    if (drain["Route"] != route or drain["Plan"] != plan or drain["GrantID"] != proof["GrantID"]
            or drain["Watermark"] != proof["Watermark"] or number(drain["Watermark"]) <= number(original["At"])):
        raise ValueError("missing drain")
    ticket = terminals.get("/".join([route, plan, ident]))
    if proof["Outcome"] == "NOT_ADMITTED":
        if ticket or proof["Ticket"] or review["Outcome"] != "NOT_EXECUTED":
            raise ValueError("invalid rejection")
        return
    if not ticket or digest(ticket) != proof["Ticket"] or ticket["Outcome"] != proof["Outcome"]:
        raise ValueError("unconfirmed ticket")
    if ticket["Outcome"] == "RECONCILED":
        page = proofs[ticket["Proof"]]
        if (ident not in page["Terminal"] or page["Route"] != route or page["Plan"] != plan
                or page["GrantID"] != drain["GrantID"] or ticket["GrantID"] != drain["GrantID"]):
            raise ValueError("mismatched proof")
    elif ticket["Outcome"] != "FINISHED" or review["Outcome"] != "TERMINATED":
        raise ValueError("unknown terminal state")


def _regional(records, site):
    routes, marks = {}, {}
    tickets, unresolved = Counter(), []
    active, drained, sources = {}, {}, {}
    issues = set()
    proofs, tickets_closed, resolved, reviews = {}, {}, {}, {}
    for role, path, v, _ in records:
        kind, _, key = path.partition("/")
        if role == "region":
            route = ""
            if kind in {"applied", "active", "drain", "drained", "terminal"}:
                route = _path("/".join(key.split("/")[:3]))
            if route and route.partition("/")[0] != site:
                raise ValueError("regional route in wrong inventory")
            if kind == "applied":
                name, grant = _grant(v["Grant"])
                if name != key:
                    raise ValueError("grant route mismatch")
                grant.update(active=number(v["Active"]), frozen=_flag(v["Frozen"]),
                             drained=_flag(v["Drained"]), proof_required=_flag(v["Grant"].get("requireProof", False)))
                if "signature" in v["Grant"]:
                    grant["signed_digest"] = digest(v["Grant"])
                if "Group" in v:
                    grant["group"] = checked_digest(v["Group"])
                if any(k in v for k in ("Accepted", "Completed", "Settled")):
                    if (number(v.get("Accepted", 0)) != grant["active"]
                            + number(v.get("Completed", 0)) + number(v.get("Settled", 0))):
                        issues.add("execution-count-mismatch")
                sources[route] = v.get("DrainSource")
                routes[name] = grant
            elif kind == "active":
                identifier(key[len(route)+1:])
                active[key] = checked_digest(v)
                tickets[route] += 1
            elif kind == "drain":
                if (v["Route"] == route and key == route + "/" + v["GrantID"] + "/" + digest(v)
                        and all(number(v[k]) == 0 for k in ("Queued", "Retrying", "InFlight", "KV"))
                        and checked_digest(v["SourceDigest"]) and number(v["Watermark"], 1)):
                    proofs[digest(v)] = v
            elif kind == "drained":
                if v["Route"] == route and key == route + "/" + v["Plan"]:
                    drained[route, v["GrantID"], v["Plan"]] = digest(v)
            elif kind == "terminal":
                tickets_closed[key] = v
        elif kind == "resolution":
            reviews[key] = v
        elif kind == "request":
            trace = v["Trace"]
            state = trace["State"]
            if state == "RECONCILED":
                resolved[key] = trace
            elif state not in {"FINISHED", "REJECTED"}:
                unresolved.append(digest(key.encode()))
        elif kind == "fence":
            mark = dict(generation=number(v["Generation"], 1), policy=number(v["Version"], 1),
                        plan=checked_digest(v["Plan"]), policy_digest=checked_digest(v["Policy"]))
            if "Group" in v:
                mark["group"] = checked_digest(v["Group"])
            marks[_path(key)] = mark
    for key, plan in active.items():
        route, _, ident = key.rpartition("/")
        if (routes.get(route, {}).get("plan") != plan
                or "/".join((route, plan, ident)) in tickets_closed):
            issues.add("ticket-plan-mismatch")
    for key in sorted(set(resolved) | set(reviews)):
        try:
            _resolution(site, key, resolved[key], reviews[key], proofs, tickets_closed)
        except (KeyError, TypeError, ValueError, AttributeError):
            unresolved.append(digest(key.encode()))
    for route, row in routes.items():
        row["tickets"] = tickets.pop(route, 0)
        proof = proofs.get(drained.get((route, row["grant"], row["plan"])))
        row["proof"] = bool(proof and proof["SourceDigest"] == sources[route])
    return dict(routes=routes, marks=marks, unresolved=sorted(unresolved),
                orphan_tickets=sum(tickets.values()), issues=sorted(issues))


def inventory(blob, *, site, trust, key, snapshot, source):
    rows = records(blob, control=site == "control")
    data = _control(rows) if site == "control" else _regional(rows, site)
    return dict(format=1, storage=LAYOUT, site=identifier(site), revision=revision(blob),
                trust=number(trust, 1), key=checked_digest(key), snapshot=checked_digest(snapshot),
                source=checked_digest(source), **data)


def export(snapshot: Path, snapshot_digest: str, dump: Path, dump_digest: str, site, trust, key):
    restore.verify(snapshot, snapshot_digest)
    with dump.open("rb") as f:
        raw = f.read(128 * 1024 * 1024 + 1)
    if len(raw) > 128 * 1024 * 1024 or digest(raw) != dump_digest:
        raise ValueError("oversized export or untrusted dump digest")
    blob = loads(raw)
    restore.match_revision(snapshot, revision(blob))
    return inventory(blob, site=site, trust=trust, key=key, snapshot=snapshot_digest, source=dump_digest)
