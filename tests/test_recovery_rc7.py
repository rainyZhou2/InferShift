import base64
import hashlib
import json
import unittest
import zlib

from tools import recovery, recovery_export
import test_recovery

PLAN_KEY = "team/chat/plan"
ROUTE = test_recovery.ROUTE
PREFIX = "control/v1/"


def physical(entries):
    def encode(raw):
        return base64.b64encode(raw).decode()

    rows = [{"key": encode(("/infershift/" + key).encode()), "value": encode(raw),
             "mod_revision": rev} for key, (raw, rev) in entries.items()]
    return {"header": {"revision": "100"}, "count": str(len(rows)), "kvs": rows}


def packed(value):
    return b"\0z1" + zlib.compress(json.dumps(value).encode())


def page(entries, bucket, values):
    raw = json.dumps(values).encode()
    key = "@page/" + bucket
    entries[PREFIX + key] = (b"\0z1" + zlib.compress(raw), 90)
    entries[PREFIX + "@seal/" + key] = (hashlib.sha256(raw).hexdigest().encode(), "90")


def stage(entries, path, raw):
    digest = hashlib.sha256(raw).hexdigest()
    domain = path.split("/", 2)
    prefix = "/".join(domain[:2]) + "/@blob/" + digest + "/"
    for i, offset in enumerate(range(0, len(raw), 448 << 10)):
        entries[prefix + f"{i:04d}"] = (raw[offset:offset+(448 << 10)], i+1)
    entries[path] = (b"\0b1" + digest.encode(), 90)
    return prefix


class RC7Recovery(unittest.TestCase):
    def setUp(self):
        self.rig = test_recovery.RecoveryTests()
        self.rig.setUp()
        self.rows = {path: (json.dumps(v).encode(), 1) for path, v in self.rig.control.items()}
        self.plan = PREFIX + "plans/" + PLAN_KEY
        self.fence = "fences/" + ROUTE
        self.intent = PREFIX + "atomic-intents/" + PLAN_KEY + "/grant"

    def inventory(self, rows, site="control"):
        return recovery_export.inventory(physical(rows), site=site, key=test_recovery.OLD_KEY,
                                         snapshot=test_recovery.PLAN, source=test_recovery.PLAN, trust=1)

    def report(self, regional=None):
        site = regional or self.rig.inventory("east", self.rig.site)
        return recovery.compare(self.inventory(self.rows), [site], self.rig.policy)

    def test_verified_pages_shadow_old_rows_and_tombstones_in_any_order(self):
        page(self.rows, "r04", {self.fence: self.rig.control[PREFIX + self.fence]})
        page(self.rows, "r23", {"ledger/gpu": {"Used": 1}})
        page(self.rows, "r02", {"ledger/stale": None})
        page(self.rows, "m04", {"managed/team/chat/east/0": None})
        del self.rows[PREFIX + self.fence]
        self.rows[PREFIX + "ledger/gpu"] = (b'{"Used":2}', 7)
        self.rows[PREFIX + "ledger/stale"] = (b'{"Used":3}', 6)
        self.rows[PREFIX + "managed/team/chat/east/0"] = (b'"old"', 6)
        self.assertEqual(self.report()["action"], "TIGHTEN_ONLY")
        self.rows = dict(reversed(self.rows.items()))
        self.assertEqual(self.report()["action"], "TIGHTEN_ONLY")

    def test_missing_unpaired_misplaced_or_tampered_pages_never_use_legacy(self):
        page(self.rows, "r23", {"ledger/gpu": {"Used": 1}})
        row = PREFIX + "@page/r23"
        seal = PREFIX + "@seal/@page/r23"
        for name, value in [(row, None), (seal, None), (seal, (b"0"*64, 90)),
                            (seal, (self.rows[seal][0], 91)), (row, (self.rows[row][0], 101))]:
            with self.subTest(name=name, value=value), self.assertRaises(ValueError):
                changed = self.rows.copy()
                if value:
                    changed[name] = value
                else:
                    del changed[name]
                self.inventory(changed)
        page(self.rows, "r01", {"ledger/gpu": {"Used": 1}})
        with self.assertRaises(ValueError):
            self.inventory(self.rows)

    def test_authoritative_pages_can_be_compressed_blobs(self):
        page(self.rows, "r23", {"ledger/gpu": {"Used": 1}})
        del self.rows[PREFIX + "ledger/gpu"]
        path = PREFIX + "@page/r23"
        stage(self.rows, path, self.rows[path][0])
        self.rows[self.plan] = (packed(self.rig.control[self.plan]), 80)
        self.assertEqual(self.report()["action"], "TIGHTEN_ONLY")

    def test_blob_blocks_verified_before_decoding_even_for_other_published_rows(self):
        prefix = stage(self.rows, PREFIX + "proof/large", json.dumps("a" * 800000).encode())
        self.rows[PREFIX + "@blob/" + "f"*64 + "/0002"] = (b"partial", 5)
        self.rows[PREFIX + "@blob-gc/pending/" + "f"*64] = (b"1", 5)
        self.rows[PREFIX + "@blob-gc/import"] = (b"done", 8)
        self.assertEqual(self.report()["action"], "TIGHTEN_ONLY")
        for fault in ("missing", "renamed", "tampered", "late"):
            with self.subTest(fault=fault), self.assertRaises(ValueError):
                rows = self.rows.copy()
                block, rev = rows.pop(prefix + "0000")
                if fault == "renamed":
                    rows[prefix + "0002"] = (block, rev)
                if fault == "tampered":
                    rows[prefix + "0000"] = (b"x" + block[1:], rev)
                if fault == "late":
                    rows[prefix + "0000"] = (block, 99)
                self.inventory(rows)

    def test_invalid_compression_and_unsupported_physical_formats_stop_export(self):
        for raw in [packed({})[:-1], packed({}) + b"extra", b"\0z1x", b"\0b1bogus", b"\0z2unknown"]:
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                self.inventory(dict(self.rows, **{PREFIX+"proof/large": (raw, 7)}))

    def test_regional_pointer_must_use_its_own_store(self):
        rows = {"router/v1/request/team/chat/req": (packed({"Trace": {"State": "STARTING"}}), 5)}
        prefix = stage(rows, "region/v1/applied/" + ROUTE, packed(self.rig.state))
        region = self.inventory(rows, "east")
        self.assertEqual(region["routes"][ROUTE]["order"], [1, 7, 9])
        self.assertEqual(self.report(region)["action"], "HOLD")
        rows[prefix.replace("region/", "router/") + "0000"] = rows.pop(prefix + "0000")
        with self.assertRaises(ValueError):
            self.inventory(rows, "east")

    def test_atomic_intents_cannot_hide_conflict_or_higher_trust(self):
        other = dict(self.rig.command, grantId="other")
        self.rows[self.intent.replace("/grant", "/other")] = (packed([other]), 9)
        self.assertIn("control-order-conflict", self.report()["issues"])
        other.update(trustGeneration=5, grantSeq=10)
        self.rows[self.intent.replace("/grant", "/other")] = (packed([other]), 10)
        report = self.report()
        self.assertEqual(report["action"], "HOLD")
        self.assertEqual(report["trust_floor"], 5)

    def test_atomic_reservation_requires_matching_outbox_and_managed_owner(self):
        plan = dict(self.rig.control[self.plan], Request={"atomicShards": True},
                    Policy={"Regional": {"east": "executor"}})
        self.rows[self.plan] = (json.dumps(plan).encode(), 17)
        page(self.rows, "m04", {"managed/team/chat/east/0": "plan"})
        self.assertEqual(self.report()["action"], "HOLD")
        self.rows[self.intent] = (packed([self.rig.command]), 17)
        self.assertEqual(self.report()["action"], "TIGHTEN_ONLY")
        page(self.rows, "m04", {"managed/team/chat/east/0": "wrong"})
        self.assertEqual(self.report()["action"], "HOLD")

    def test_every_reserved_route_needs_its_own_owner(self):
        second = dict(self.rig.command, grantId="other", limits=[dict(self.rig.command["limits"][0], pool="b")])
        self.rig.control[self.plan]["Commands"].append(second)
        self.rig.control[PREFIX + "fences/east/b/chat"] = dict(Epoch=7, Seq=9, Owner="")
        self.rig.site["region/v1/applied/east/b/chat"] = dict(self.rig.state, Grant=second, Drained=True)
        self.assertEqual(self.rig.report()["action"], "HOLD")

    def test_router_equal_version_needs_matching_plan_and_effective_policy(self):
        decision = {"planId": "plan"}
        policy = dict(Version=5, TTFTms=100, TPOTms=5)
        self.rig.control[self.plan].update(Decision=decision, Policy=dict(TTFTms=80, TPOTms=7))
        self.rig.command["planDigest"] = recovery_export.digest(decision)
        self.rig.state["Grant"] = self.rig.command.copy()
        self.rig.control[PREFIX + "routing/policy/team/chat/"] = policy
        mark = dict(Generation=7, Version=5, Plan=self.rig.command["planDigest"],
                    Policy=recovery_export.digest(dict(policy, TTFTms=80)))
        self.rig.site["router/v1/fence/" + PLAN_KEY] = mark
        self.assertEqual(self.rig.report()["action"], "TIGHTEN_ONLY")
        for field in ("Plan", "Policy", "Group"):
            with self.subTest(field=field):
                self.rig.site["router/v1/fence/" + PLAN_KEY] = dict(mark, **{field: test_recovery.PLAN})
                self.assertEqual(self.rig.report()["action"], "HOLD")

    def test_valid_newer_command_does_not_mask_prior_conflicting_intents(self):
        self.rig.control[PREFIX + "intents/earlier"] = dict(self.rig.command, grantId="earlier", grantSeq=7)
        self.rig.control[PREFIX + "intents/conflict"] = dict(self.rig.command, grantId="conflict", grantSeq=7)
        self.assertIn("control-order-conflict", self.rig.report()["issues"])

    def test_obsolete_key_from_previous_command_cannot_be_reused(self):
        self.rig.control[PREFIX + "intents/old"] = dict(self.rig.command, grantId="old", grantSeq=8, keyId="new")
        self.assertIn("old-key-id", self.rig.report()["issues"])

    def test_live_permit_without_group_cannot_lower_trust_floor(self):
        self.rig.control[PREFIX+"atomic-live/"+PLAN_KEY] = dict(
            Trust=3, Plan=test_recovery.PLAN, Group=test_recovery.PLAN,
            Resources=test_recovery.PLAN, Atomic=test_recovery.PLAN)
        report = self.rig.report()
        self.assertEqual(report["trust_floor"], 3)
        self.assertEqual(report["action"], "HOLD")

    def test_quota_follows_original_first_step_even_when_stop_grant_is_zero(self):
        limit = dict(self.rig.command["limits"][0], incrementRps=4, retryRps=2, maxInFlight=3)
        decision = dict(steps=[dict(limits=[limit])])
        self.rig.control[self.plan].update(QuotaTracked=True, Decision=decision)
        self.rig.command["planDigest"] = recovery_export.digest(decision)
        self.rig.state["Grant"] = self.rig.command.copy()
        usage = dict(RPS=6, InFlight=3, GPUs=0)
        self.rig.control[PREFIX + "used/team/chat/"] = usage
        self.assertEqual(self.rig.report()["action"], "TIGHTEN_ONLY")
        usage["RPS"] = 4
        self.assertEqual(self.rig.report()["action"], "HOLD")

    def test_active_ticket_must_match_installed_plan_and_accounting(self):
        self.rig.state.update(Active=1, Accepted=4, Completed=2, Settled=1)
        ticket = "region/v1/active/" + ROUTE + "/t"
        self.rig.site[ticket] = test_recovery.PLAN
        self.assertEqual(self.rig.report()["action"], "TIGHTEN_ONLY")
        self.rig.site[ticket] = test_recovery.OLD_KEY
        self.assertEqual(self.rig.report()["action"], "HOLD")
        self.rig.site[ticket] = test_recovery.PLAN
        self.rig.state["Completed"] = 3
        self.assertEqual(self.rig.report()["action"], "HOLD")

    def test_partial_drain_page_cannot_substitute_for_final_proof(self):
        self.rig.command["requireProof"] = True
        self.rig.state.update(Grant=self.rig.command, Drained=True, DrainSource=test_recovery.PLAN)
        proof = dict(Route=ROUTE, Plan=test_recovery.PLAN, GrantID="grant", SourceDigest=test_recovery.PLAN,
                     Watermark=8, Queued=0, Retrying=0, InFlight=0, KV=0)
        key = "region/v1/drain/" + ROUTE + "/grant/" + recovery_export.digest(proof)
        self.rig.site[key] = proof
        self.assertEqual(self.rig.report()["action"], "HOLD")
        self.rig.site["region/v1/drained/" + ROUTE + "/" + test_recovery.PLAN] = proof
        self.assertEqual(self.rig.report()["action"], "TIGHTEN_ONLY")

    def test_persisted_signed_sets_contribute_even_if_plan_and_intent_are_older(self):
        command = dict(self.rig.command, trustGeneration=4, grantSeq=12, grantId="later", signature="sig")
        for name, value in [("signed/later", command), ("signed-set/" + PLAN_KEY + "/later", [command])]:
            with self.subTest(name=name):
                self.rig.control[PREFIX + name] = value
                report = self.rig.report()
                self.assertEqual(report["action"], "HOLD")
                self.assertEqual(report["routes"][0]["floor"], [4, 7, 12])
                del self.rig.control[PREFIX + name]

    def test_unchecked_legacy_inventory_needs_reexport(self):
        ctl = self.inventory(self.rows)
        region = self.rig.inventory("east", self.rig.site)
        for source in (ctl, region):
            previous = source.pop("storage", None)
            self.assertEqual(recovery.compare(ctl, [region], self.rig.policy)["action"], "HOLD")
            source["storage"] = previous

    def test_published_blob_requires_a_staging_revision(self):
        prefix = stage(self.rows, self.plan, packed(self.rig.control[self.plan]))
        source = physical(self.rows)
        row = next(item for item in source["kvs"] if prefix.encode() in base64.b64decode(item["key"]))
        del row["mod_revision"]
        with self.assertRaises(ValueError):
            recovery_export.inventory(source, site="control", key=test_recovery.OLD_KEY,
                                      snapshot=test_recovery.PLAN, source=test_recovery.PLAN, trust=1)

    def test_page_seal_without_revision_rejected(self):
        page(self.rows, "r23", {"ledger/gpu": {"Used": 1}})
        source = physical(self.rows)
        del source["kvs"][-1]["mod_revision"]
        with self.assertRaises(ValueError):
            recovery_export.inventory(source, site="control", key=test_recovery.OLD_KEY,
                                      snapshot=test_recovery.PLAN, source=test_recovery.PLAN, trust=1)

    def test_signed_grant_mismatch_including_signature_blocks_review(self):
        self.rig.control[PREFIX + "intents/grant"] = self.rig.command
        signed = dict(self.rig.command, signature="original")
        self.rig.control[PREFIX + "signed/grant"] = signed
        self.rig.state["Grant"] = signed.copy()
        self.assertEqual(self.rig.report()["action"], "TIGHTEN_ONLY")
        self.rig.state["Grant"]["signature"] = "different"
        self.assertEqual(self.rig.report()["action"], "HOLD")

    def test_inconsistent_indexed_plan_state_preserves_higher_trust(self):
        self.rig.control[PREFIX + "regional-state/" + PLAN_KEY] = dict(
            State="COMMITTED", Version=12, Plan=test_recovery.PLAN, Trust=31,
            Reserved=True, QuotaTracked=True, Atomic=test_recovery.OLD_KEY, Resources=test_recovery.PLAN)
        report = self.rig.report()
        self.assertEqual(report["trust_floor"], 31)
        self.assertEqual(report["action"], "HOLD")

    def test_missing_route_cannot_hide_behind_matching_total_charges(self):
        limit = self.rig.command["limits"][0]
        decision = dict(steps=[dict(limits=[limit, dict(limit, pool="b")])])
        self.rig.control[self.plan]["Decision"] = decision
        self.rig.command["planDigest"] = recovery_export.digest(decision)
        self.rig.state["Grant"] = self.rig.command.copy()
        self.assertEqual(self.rig.report()["action"], "HOLD")

    def test_pending_plan_does_not_require_a_serving_policy(self):
        self.rig.control[PREFIX + "routing/policy/team/chat/"] = dict(Version=1, TTFTms=100, TPOTms=8)
        self.rig.control[PREFIX + "plans/team/chat/new"] = dict(
            ID="new", Domain="team/chat/", Version=1, Reserved=False, State="PENDING",
            Decision=dict(steps=None), Policy=dict(TTFTms=0, TPOTms=0), Commands=None)
        self.assertEqual(self.rig.report()["action"], "TIGHTEN_ONLY")

    def test_indexed_routes_need_their_original_revision_and_binding(self):
        limits = [dict(self.rig.command["limits"][0], pool="p" + str(i)) for i in range(65)]
        decision = dict(steps=[dict(limits=limits)], atomicDigest=test_recovery.PLAN)
        common = dict(Plan=recovery_export.digest(decision), Atomic=test_recovery.PLAN,
                      Resources=recovery_export.digest({"gpu": 1}))
        key = "team/chat/indexed"
        plan = dict(State="PROPOSED", Version=3, Reserved=False, QuotaTracked=False, Applied=0,
                    Charges={"gpu":1}, Request=dict(atomicShards=True), Decision=decision)
        state = dict(common, State="PROPOSED", Version=3, Reserved=False, QuotaTracked=False, Trust=0)
        for role, value in [("plans", plan), ("regional-state", state)]:
            self.rows[PREFIX + role + "/" + key] = (packed(value), 97)
        bucket = str(hashlib.sha256(b"east").digest()[0] % 16)
        routes = dict(Executor="actor", Bindings=[dict(Limit=l) for l in limits])
        index = dict(common, Digests={"east": recovery_export.digest(routes)})
        self.rows[PREFIX + "regional-index/" + key] = (packed(index), 12)
        route_key = PREFIX + "regional-routes/" + key + "/" + bucket
        self.rows[route_key] = (packed(dict(east=routes)), 12)
        self.assertEqual(self.report()["action"], "TIGHTEN_ONLY")
        self.rows[route_key] = (packed(dict(east=routes)), 13)
        self.assertEqual(self.report()["action"], "HOLD")
        self.rows[route_key] = (packed(dict(east=dict(routes, Executor="other"))), 12)
        self.assertEqual(self.report()["action"], "HOLD")

    def test_applied_group_must_match_commit_for_same_grant(self):
        self.rig.command.update(leaseUntil=15)
        self.rig.command["limits"][0]["incrementRps"] = 1
        self.rig.control[self.plan]["State"] = "VERIFYING"
        commit = {"Plan": test_recovery.PLAN, "Resources": test_recovery.OLD_KEY}
        self.rig.control[PREFIX + "activation/" + PLAN_KEY] = commit
        self.rig.state.update(Grant=self.rig.command, Group=recovery_export.digest(commit))
        self.assertEqual(self.rig.report()["action"], "TIGHTEN_ONLY")
        self.rig.state["Group"] = test_recovery.PLAN
        self.assertEqual(self.rig.report()["action"], "HOLD")

    def test_oversized_repeated_data_cannot_escape_decompression_limit(self):
        stream = zlib.compressobj()
        block = b" " * (1 << 20)
        raw = b"".join(stream.compress(block) for _ in range(64)) + stream.compress(b"1") + stream.flush()
        self.rows[PREFIX + "proof/large"] = (b"\0z1" + raw, 9)
        with self.assertRaises(ValueError):
            self.inventory(self.rows)

    def test_junk_reserved_physical_records_cannot_mask_partial_data(self):
        for kind in ("@page/r24", "@blob-gc/pending/bogus", "@unknown", "@blob/hash/0000"):
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                self.inventory({**self.rows, PREFIX + kind: (b"true", 2)})
