import argparse
import json
import re
import statistics
from pathlib import Path

DIGEST = re.compile("sha256:[0-9a-f]{64}")
METRICS = ("TTFT99", "TPOT99", "PrefillTokens", "PeakKV", "Good", "Delivered",
           "Interrupted", "Rejected", "Timeout", "Cancelled")
OUTCOMES = ("Delivered", "Interrupted", "Rejected", "Timeout", "Cancelled")


def check_metrics(row):
    if any(type(row[k]) is not int or not 0 <= row[k] < 2**53 for k in ("Logical", *METRICS)):
        raise ValueError("invalid metric")
    if (not row["Logical"] or row["Good"] > row["Delivered"] or
            sum(row[k] for k in OUTCOMES) != row["Logical"]):
        raise ValueError("inconsistent outcomes")


def compare(run, observed):
    if observed["split"] != "holdout" or not observed["incident"]:
        raise ValueError("missing independent incident")
    for key in ("TraceHash", "Calibration", "Policy"):
        if not DIGEST.fullmatch(run[key]) or run[key] != observed[key]:
            raise ValueError("different inputs")
    if run["Scenario"] != observed["Scenario"]:
        raise ValueError("different scenario")
    actual = observed["Metrics"]
    check_metrics(actual)
    out = {}
    for regime in ("Predicted", "Cold"):
        pred = run[regime]
        check_metrics(pred)
        if pred["Logical"] != actual["Logical"]:
            raise ValueError("different requests")
        errors = {}
        for key in METRICS:
            if key in ("TTFT99", "TPOT99") and not min(actual[key], pred[key]):
                errors[key] = None
                continue
            delta = pred[key] - actual[key]
            errors[key] = dict(delta=delta, absolute=abs(delta),
                               relative=delta / actual[key] if actual[key] else None)
        out[regime] = errors
    return out


def summarize(pairs):
    incidents = {}
    for run, observed in pairs:
        key = observed["incident"]
        if key in incidents:
            raise ValueError("duplicate incident")
        incidents[key] = compare(run, observed)
    if not incidents:
        raise ValueError("no data")
    summary = {}
    for regime in ("Predicted", "Cold"):
        values = {}
        for metric in METRICS:
            rows = [x[regime][metric] for x in incidents.values() if x[regime][metric] is not None]
            values[metric] = dict(samples=len(rows),
                                  medianAbsolute=statistics.median(x["absolute"] for x in rows) if rows else None,
                                  underestimated=sum(x["delta"] < 0 for x in rows),
                                  overestimated=sum(x["delta"] > 0 for x in rows))
        summary[regime] = values
    return dict(incidents=incidents, summary=summary, writeEnabled=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--pair", nargs=2, type=Path, action="append", required=True,
                        metavar=("SIMULATION", "MEASURED"))
    args = parser.parse_args()
    try:
        report = summarize((json.loads(a.read_text()), json.loads(b.read_text())) for a, b in args.pair)
    except (OSError, ValueError, KeyError, TypeError):
        parser.error("invalid or unmatched holdout evidence")
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
