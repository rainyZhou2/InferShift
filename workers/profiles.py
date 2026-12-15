"""Offline, exact-workload capacity curves. A candidate has no publication authority."""
from copy import deepcopy
from dataclasses import dataclass
import hashlib
from statistics import median

from workers.calibrate import fit
from workers.evidence import encode
from workers.site_calibration import Rejected, validate_profile, verified_reports
from workers.telemetry import check, number, percentile


LATENCIES = ("ttftMs", "tpotMs", "terminalMs")
AXES = ("key", "maxBatch", "maxInFlight", "inputTokens", "outputTokens", "sharedPrefixTokens")
DEPLOYMENT = ("source", "model", "version", "engine", "hardwareDigest", "configDigest", "runtime",
              "maxBatch", "requireEngineIdentity")


def _digest(value):
    return "sha256:" + hashlib.sha256(encode(value)).hexdigest()


def _axes(profile):
    return tuple(profile.get(k, 0) for k in AXES) + (tuple(map(tuple, profile.get("workload", []))),)


def _catalog(data, as_of):
    check(set(data) == {"revision", "until", "maxAgeSec", "holdoutFrom", "maxDriftPct", "profiles"})
    check(all(number(n) and n > 0 for n in (data["revision"], data["until"], data["maxAgeSec"],
                                           data["holdoutFrom"], data["maxDriftPct"], as_of)))
    check(number(data["revision"] + 1) and data["maxDriftPct"] <= 100)
    check(isinstance(data["profiles"], list) and 1 <= len(data["profiles"]) <= 64)
    if as_of >= data["until"]:
        raise Rejected("expired-catalog")
    cells, deployments, batches = {}, {}, {}
    for item in data["profiles"]:
        check(set(item) == {"profile", "errorRPS"})
        p = validate_profile(item["profile"])
        check(number(item["errorRPS"]) and item["errorRPS"] < p["predictedRPS"])
        deployment = tuple(p.get(k) for k in DEPLOYMENT)
        check(deployments.setdefault(p["key"], deployment) == deployment)
        check(batches.setdefault(p["configDigest"], p.get("maxBatch")) == p.get("maxBatch"))
        check(_axes(p) not in cells)
        cells[_axes(p)] = item
    return cells


def _partition(data, cells, ordered, as_of):
    groups = {key: [] for key in cells}
    for report in ordered:
        profile = report["run"]["profile"]
        key = _axes(profile)
        if key not in cells or cells[key]["profile"] != profile:
            raise Rejected("profile-mismatch")
        if report["end"] > as_of:
            raise Rejected("future-evidence")
        if as_of - report["start"] >= data["maxAgeSec"]:
            raise Rejected("stale-evidence")
        # The split is frozen once for all cells. Even a partially overlapping ramp is ineligible.
        held = report["run"]["holdout"]
        if (held and report["start"] < data["holdoutFrom"]) or (not held and report["end"] > data["holdoutFrom"]):
            raise Rejected("holdout-overlap")
        groups[key].append(report)
    if not all(groups.values()):
        raise Rejected("missing-profile")
    return groups


def _p99(rows):
    return {k: percentile([r[k] for r in rows]) for k in LATENCIES}


def _steps(profile, reports):
    points = []
    for i, rate in enumerate(profile["steps"]):
        attempts = [(v["run"]["holdout"], v["steps"][i]) for v in reports if i < len(v["steps"])]
        rows = [r for _, step in attempts for r in step["requests"]]
        point = dict(rps=rate, attempts=len(attempts), passed=sum(s["passed"] for _, s in attempts),
                     requests=len(rows), good=sum(s["good"] for _, s in attempts), p99=_p99(rows))
        for held, name in ((False, "trainingP99"), (True, "holdoutP99")):
            tails = [_p99(step["requests"]) for split, step in attempts if split == held and step["passed"]]
            point[name] = {k: max(row[k] for row in tails) for k in LATENCIES} if tails else None
        points.append(point)
    return points


@dataclass(frozen=True)
class Incident:
    start: int
    end: int
    name: str
    holdout: bool
    rps: int
    ttftMs: int
    tpotMs: int
    terminalMs: int

    @classmethod
    def read(cls, report):
        run = report["run"]
        # A lower offered rate may have worse tail latency than the last successful step.
        passed = [_p99(s["requests"]) for s in report["steps"] if s["passed"]]
        if not passed:
            # A fully measured first-step SLO failure counts against an independent prediction.
            passed.append(_p99(report["steps"][0]["requests"]))
        tails = [max(row[k] for row in passed) for k in LATENCIES]
        rate = report.get("measurement", {}).get("ActualRPS", 0)
        return cls(report["start"], report["end"], run["incident"], run["holdout"], rate, *tails)


def _window(rows):
    if not rows:
        return None
    return dict(start=rows[0].start, end=rows[-1].end, incidents=len(rows))


def _errors(predictions, holdout):
    result = {}
    for field, estimate in predictions.items():
        residuals = [estimate - getattr(row, field) for row in holdout]
        absolute = sorted(map(abs, residuals))
        result[field] = dict(minSigned=min(residuals), maxSigned=max(residuals),
                             medianAbs=median(absolute), p95Abs=absolute[(95*len(absolute)-1)//100],
                             maxAbs=absolute[-1])
        if field == "rps":
            ratios = [estimate / v.rps for v in holdout if v.rps]
            result[field].update(overestimates=sum(r > 0 for r in residuals),
                                 medianRateRatio=median(ratios) if ratios else None)
    return result


def _check_update(profile, reserve, update):
    check(update["profileDigest"] == _digest(profile) and "runtime" in profile and "maxBatch" in profile)
    check(all(number(update[k]) for k in ("maxRPS", "safeRPS", "errorRPS", *LATENCIES)))
    check(update["errorRPS"] >= reserve and update["maxRPS"] <= profile["predictedRPS"])
    check(update["safeRPS"] in profile["steps"] and update["safeRPS"] <= update["maxRPS"] - update["errorRPS"])
    check(profile["predictedMs"] <= update["ttftMs"] <= profile["ttftMs"])
    check(profile["predictedTPOT"] <= update["tpotMs"] <= profile["tpotMs"])
    check(0 < update["terminalMs"] <= profile["deadlineMs"])


def _proposal(profile, error, max_drift_pct, curve, train):
    fitted, residual = curve["fitted"], curve["fittedError"]
    if "runtime" not in profile or "maxBatch" not in profile:
        raise Rejected("unbound-profile")
    if residual["rps"]["maxAbs"] > error:
        raise Rejected("rate-drift")
    update = dict(profileDigest=curve["profileDigest"], errorRPS=error)
    for k in LATENCIES:
        delta = residual[k]["maxAbs"]
        bound = max(getattr(row, k) for row in train)
        estimate = max(bound, fitted[k] + delta, curve["baseline"].get(k, 0))
        limit = profile["deadlineMs" if k == "terminalMs" else k]
        if 100 * delta > fitted[k] * max_drift_pct or estimate > limit:
            raise Rejected("latency-drift")
        update[k] = estimate
    # Keep the original reserve after fitting. Round down to a rate actually passed in every ramp.
    cap = min(profile["predictedRPS"] - curve["offlineMargin"]["ErrorRPS"], min(row.rps for row in train))
    rates = []
    for point in curve["steps"]:
        if point["rps"] > cap - error or point["passed"] != len(train) + curve["holdout"]["incidents"]:
            continue
        # Comparing only each ramp's peak can hide a regression at the lower offered rates.
        for k, before in point["trainingP99"].items():
            if 100 * abs(point["holdoutP99"][k] - before) > before * max_drift_pct:
                raise Rejected("latency-drift")
        rates.append(point["rps"])
    if not rates:
        raise Rejected("no-tested-rate")
    update.update(maxRPS=cap, safeRPS=max(rates))
    _check_update(profile, error, update)
    return update


def _curve(item, reports, max_drift_pct):
    p = item["profile"]
    incidents = [Incident.read(v) for v in reports]
    train = [v for v in incidents if not v.holdout]
    holdout = [v for v in incidents if v.holdout]
    baseline = dict(rps=p["predictedRPS"], ttftMs=p["predictedMs"], tpotMs=p["predictedTPOT"])
    curve = dict(profile=deepcopy(p), profileDigest=_digest(p), dataDigest=_digest([r["digest"] for r in reports]),
                 training=_window(train), holdout=_window(holdout), steps=_steps(p, reports), baseline=baseline)
    try:
        if len(holdout) < 3 or len(holdout)*5 < len(incidents):
            raise Rejected("insufficient-holdout")
        margin = fit(dict(incident=v.name, split="holdout" if v.holdout else "calibration",
                          predicted=baseline["rps"], measured=v.rps) for v in incidents)
        curve["offlineMargin"] = margin
        if margin["status"] != "CALIBRATED":
            raise Rejected("insufficient-calibration")
        fitted = dict(rps=sum(v.rps for v in train)//len(train))
        for k in LATENCIES:
            fitted[k] = (sum(getattr(v, k) for v in train) + len(train) - 1)//len(train)
        curve.update(fitted=fitted, baselineError=_errors(baseline, holdout), fittedError=_errors(fitted, holdout))
        update = _proposal(p, item["errorRPS"], max_drift_pct, curve, train)
        update["holdoutError"] = _errors(dict(rps=update["safeRPS"], **{k: update[k] for k in LATENCIES}), holdout)
        return curve, update
    except Rejected as exc:
        curve["reason"] = str(exc)
        return curve, None


def evaluate(catalog, reports, as_of):
    """Replay a frozen catalog against serial benchmark reports using explicit Unix seconds."""
    try:
        cells = _catalog(catalog, as_of)
        ordered = verified_reports(reports)
        groups = _partition(catalog, cells, ordered, as_of)
        result = dict(status="UNKNOWN", asOf=as_of, catalogDigest=_digest(catalog),
                      evidenceDigest=_digest([v["digest"] for v in ordered]), curves=[])
        updates = []
        for key in sorted(cells):
            curve, update = _curve(cells[key], groups[key], catalog["maxDriftPct"])
            result["curves"].append(curve)
            if update is None:
                result.setdefault("reason", curve["reason"])
            else:
                updates.append(update)
        if len(updates) == len(cells):
            until = min(catalog["until"], ordered[0]["start"] + catalog["maxAgeSec"])
            result.update(status="CANDIDATE", candidate=dict(expectedRevision=catalog["revision"],
                          revision=catalog["revision"]+1, until=until, updates=updates))
        result["digest"] = _digest(result)
        return result
    except Rejected as exc:
        return dict(status="UNKNOWN", reason=str(exc))
    except (ValueError, TypeError, KeyError, IndexError, AttributeError, OverflowError, RecursionError):
        return dict(status="UNKNOWN", reason="invalid-evidence")


def lookup(catalog, report, expected_digest, profile, as_of):
    """Read an exact point from a separately pinned offline result, without interpolation."""
    try:
        cells = _catalog(catalog, as_of)
        payload = {k: v for k, v in report.items() if k != "digest"}
        if report["digest"] != expected_digest or _digest(payload) != expected_digest:
            raise Rejected("report-mismatch")
        if report["catalogDigest"] != _digest(catalog):
            raise Rejected("catalog-mismatch")
        if report["status"] != "CANDIDATE":
            raise Rejected("no-candidate")
        candidate = report["candidate"]
        check(candidate["expectedRevision"] == catalog["revision"] and candidate["revision"] == catalog["revision"] + 1)
        check(number(candidate["until"]) and candidate["until"] <= catalog["until"] and number(report["asOf"]))
        if report["asOf"] > as_of:
            raise Rejected("future-evidence")
        if as_of >= candidate["until"]:
            raise Rejected("expired-candidate")
        requested = _digest(validate_profile(profile))
        selected = None
        for key, update in zip(sorted(cells), candidate["updates"], strict=True):
            item = cells[key]
            _check_update(item["profile"], item["errorRPS"], update)
            if update["profileDigest"] == requested:
                selected = update
        if selected is None:
            raise Rejected("out-of-domain")
        return dict(status="CANDIDATE", reportDigest=expected_digest, until=candidate["until"],
                    update=deepcopy(selected))
    except Rejected as exc:
        return dict(status="UNKNOWN", reason=str(exc))
    except (ValueError, TypeError, KeyError, IndexError, AttributeError, OverflowError, RecursionError):
        return dict(status="UNKNOWN", reason="invalid-evidence")
