import argparse
import json
import math
import statistics
import sys


def fit(rows, alpha=0.05):
    if not 0 < alpha < 1:
        raise ValueError("invalid alpha")
    calibration, holdout = {}, {}
    for row in rows:
        key = row["incident"]
        predicted, measured = row["predicted"], row["measured"]
        if any(type(n) is not int or n < 0 for n in (predicted, measured)):
            raise ValueError("invalid rate")
        if row["split"] == "calibration":
            calibration[key] = max(calibration.get(key, 0), predicted - measured)
        elif row["split"] == "holdout":
            if key in holdout:
                raise ValueError("duplicate holdout incident")
            holdout[key] = predicted, measured
        else:
            raise ValueError("invalid split")
    if not holdout or calibration.keys() & holdout.keys():
        raise ValueError("missing or contaminated holdout")
    rank = math.ceil((len(calibration) + 1) * (1 - alpha))
    if rank > len(calibration):
        return {"status": "UNKNOWN", "reason": "insufficient-calibration"}
    margin = sorted(calibration.values())[rank - 1]
    results = [(max(0, p - margin), m) for p, m in holdout.values()]
    feasible = [(p, m) for p, m in results if m]
    positive = sum(p > 0 for p, m in results)
    violations = sum(p > m for p, m in results)
    bound = 1 - alpha ** (1 / positive) if positive and not violations else None
    return {
        "status": "CALIBRATED", "ErrorRPS": margin, "calibrationIncidents": len(calibration),
        "holdoutIncidents": len(results), "positive": positive, "overestimates": violations,
        "zeroFailureUpperBound": bound,
        "coverage": sum(p > 0 for p, m in feasible) / len(feasible) if feasible else None,
        "medianRateRatio": statistics.median(p / m for p, m in feasible) if feasible else None,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--alpha", type=float, default=0.05)
    args = parser.parse_args()
    print(json.dumps(fit((json.loads(line) for line in sys.stdin), args.alpha), sort_keys=True))
