"""Validate a frozen offline curve on later, independent isolated incidents."""
from collections import defaultdict
import math
from statistics import median

from workers.profiles import (DEPLOYMENT, LATENCIES, Incident, _axes, _catalog, _curve, _digest,
                              _errors, _p99, _partition, _window)
from workers.site_calibration import Rejected, verified_reports, workload


def upper95(failures, count):
    """One-sided Clopper-Pearson upper endpoint for independent incidents."""
    if not count:
        return None
    if failures == count:
        return 1.0
    if not failures:
        return 1 - .05**(1/count)
    # Invert P(X <= failures) = .05 in log space, including asymmetric tails.
    coefficients = [math.log(math.comb(count, j)) for j in range(failures+1)]
    lo, hi = 0., 1.
    for _ in range(52):
        mid = (lo+hi)/2
        a, b = math.log(mid), math.log1p(-mid)
        cdf = math.fsum(math.exp(c+j*a+(count-j)*b) for j, c in enumerate(coefficients))
        if cdf > .05:
            lo = mid
        else:
            hi = mid
    return hi


def _metered(profile, reports, cap):
    cycle = workload(profile)
    by_stratum = defaultdict(list)
    for report in reports:
        for step in report["steps"]:
            if step["rps"] > cap:
                break
            strata = defaultdict(list)
            for i, row in enumerate(step["requests"]):
                size, turn, _ = cycle[i % len(cycle)]
                strata[step["rps"], size, turn+1].append(row)
            for key, rows in strata.items():
                hits = sum(row["cachedTokens"] for row in rows) if all("cachedTokens" in row for row in rows) else None
                by_stratum[key].append((hits, key[1]*len(rows), _p99(rows)))
    return by_stratum


def _hit_rate(rows):
    if rows and all(hits is not None for hits, _, _ in rows):
        return sum(hits for hits, _, _ in rows) / sum(n for _, n, _ in rows)
    return None


def _strata(curve, fit, validation, cap, drift_pct):
    profile = curve["profile"]
    training = _metered(profile, (r for r in fit if not r["run"]["holdout"]), cap)
    screening = _metered(profile, (r for r in fit if r["run"]["holdout"]), cap)
    later = _metered(profile, validation, cap)
    curve["cache"] = []
    for key in sorted(training):
        baseline = training[key]
        before = _hit_rate(baseline)
        total = sum(n for _, n, _ in baseline)
        cached = sum(h or 0 for h, _, _ in baseline)
        tail = {k: max(p[k] for _, _, p in baseline) for k in LATENCIES}
        entry = dict(rps=key[0], inputTokens=key[1], turn=key[2], trainingHitRate=before,
                     screeningHitRate=_hit_rate(screening[key]), validationHitRate=_hit_rate(later[key]),
                     trainingP99=tail)
        if later[key]:
            entry["validationP99"] = {k: max(p[k] for _, _, p in later[key]) for k in LATENCIES}
        # Compare each incident before aggregating. A later good run cannot mask a drift.
        for hits, tokens, p99 in screening[key] + later[key]:
            if before is None or hits is None:
                entry.setdefault("reason", "cache-unobserved")
            elif 100 * abs(hits*total - cached*tokens) > drift_pct*tokens*total:
                entry.setdefault("reason", "cache-drift")
            if any(100*abs(p99[k]-tail[k]) > drift_pct*tail[k] for k in LATENCIES):
                entry.setdefault("reason", "latency-drift")
        if "reason" in entry:
            curve.setdefault("reason", entry["reason"])
        curve["cache"].append(entry)


def _audit(curve, update, samples, drift_pct):
    rows = [Incident.read(r) for r in samples]
    safe = update["safeRPS"]
    predicted = dict(rps=safe, **{k: update[k] for k in LATENCIES})
    observed = {k: [getattr(v, k) for v in rows] for k in predicted}
    violations = sum(v.rps < safe for v in rows)
    available = sum(v.rps for v in rows)
    refused = sum(max(0, v.rps-safe) for v in rows)
    goodput = [min(1, safe/v.rps) for v in rows if v.rps]
    accurate = sum(abs(v.rps-safe) <= update["errorRPS"] and all(
        100*abs(getattr(v, k)-predicted[k]) <= predicted[k]*drift_pct for k in LATENCIES) for v in rows)
    upper = upper95(violations, len(rows))
    stats = dict(**_window(rows), predicted=predicted, errors=_errors(predicted, rows),
                 observedRange={k: [min(values), max(values)] for k, values in observed.items()},
                 accurate=accurate, accuracy=accurate/len(rows), violations=violations,
                 overAdmissionRate=violations/len(rows), overAdmissionUpper95=upper,
                 rejectedRPS=refused, availableRPS=available, rejectionRate=refused/available if available else None,
                 medianRateCoverage=median(goodput) if goodput else None)
    curve["validation"] = stats
    if violations or any(abs(v.rps - curve["fitted"]["rps"]) > update["errorRPS"] for v in rows):
        curve["reason"] = "rate-drift"
    elif upper > .01:
        curve.setdefault("reason", "insufficient-confidence")
    elif stats["medianRateCoverage"] < .90:
        curve.setdefault("reason", "insufficient-coverage")
    elif not curve["profile"].get("requireEngineIdentity"):
        curve.setdefault("reason", "engine-unbound")


def evaluate_window(catalog, reports, as_of, verify_from):
    """Fit and screen before verify_from. Later incidents can only invalidate the result."""
    cells = _catalog(catalog, as_of)
    if not catalog["holdoutFrom"] < verify_from < catalog["until"]:
        raise Rejected("invalid-split")
    if not reports:
        return dict(reason="missing-profile", curves=[])
    ordered = verified_reports(reports, include_slo_failures=True)
    for report in ordered:
        p = report["run"]["profile"]
        cell = cells.get(_axes(p))
        if cell and any(p.get(k) != cell["profile"].get(k) for k in DEPLOYMENT):
            raise Rejected("deployment-changed")
        if report["start"] < verify_from < report["end"]:
            raise Rejected("validation-overlap")
    groups = _partition(catalog, cells, ordered, as_of)
    result = dict(curves=[], evidenceDigest=_digest([v["digest"] for v in ordered]),
                  until=min(catalog["until"], ordered[0]["start"]+catalog["maxAgeSec"]))
    for key in sorted(cells):
        fit = [v for v in groups[key] if v["end"] <= verify_from]
        validation = [v for v in groups[key] if v["start"] >= verify_from]
        if any(v["status"] != "OBSERVED" for v in fit):
            raise Rejected("incomplete-ramp")
        curve, update = _curve(cells[key], fit, catalog["maxDriftPct"])
        if update:
            _strata(curve, fit, validation, update["safeRPS"], catalog["maxDriftPct"])
            if validation:
                _audit(curve, update, validation, catalog["maxDriftPct"])
            else:
                curve.setdefault("reason", "missing-validation")
        if "reason" in curve:
            result.setdefault("reason", curve["reason"])
        result["curves"].append(curve)
    return result
