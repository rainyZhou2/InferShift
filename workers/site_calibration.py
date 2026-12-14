"""Bounded, open-loop incident measurements for the existing Insights calibration contract."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import math
import random
import time

from workers.calibrate import fit
from workers.evidence import DIGEST, encode
from workers.site_transport import auth, confirm_runtime, origin, request, runtime_headers
from workers.telemetry import ID, check, load, number, percentile


LIMITS = dict(seconds=180, maxInFlight=128, deadlineMs=60000, ttftMs=60000, tpotMs=60000,
              inputTokens=65536, outputTokens=4096, vocabStart=2**31, vocabSize=2**31,
              predictedMs=60000, predictedTPOT=60000, predictedRPS=10000000)


class Rejected(ValueError):
    """Stable reason code when a measurement cannot be used for calibration."""


def validate(run):
    check(set(run) == {"profile", "incident", "holdout", "seed"} and ID.fullmatch(run["incident"]))
    check(type(run["holdout"]) is bool and number(run["seed"]))
    return validate_profile(run["profile"])


def validate_profile(p):
    runtime_headers(p)
    if "maxBatch" in p:
        check(number(p["maxBatch"]) and 0 < p["maxBatch"] <= 20000)
    check(set(p) - {"runtime", "maxBatch"} == set(LIMITS) | {"key", "source", "model", "engine", "version", "steps",
                                   "hardwareDigest", "configDigest", "sharedPrefixTokens"})
    check(ID.fullmatch(p["key"]) and ID.fullmatch(p["source"]))
    check(p["engine"] in ("vllm", "sglang"))
    check(all(type(p[k]) is str and 0 < len(p[k]) <= 256 for k in ("model", "version")))
    check(all(DIGEST.fullmatch(p[k]) for k in ("hardwareDigest", "configDigest")))
    for k, upper in LIMITS.items():
        check(number(p[k]) and 0 < p[k] <= upper)
    check(p["outputTokens"] > 1 and p["vocabStart"] + p["vocabSize"] <= 2**31)
    check(number(p["sharedPrefixTokens"]) and p["sharedPrefixTokens"] <= p["inputTokens"])
    steps = p["steps"]
    check(1 <= len(steps) <= 32 and all(number(n) and 1 <= n <= 5000 for n in steps))
    check(steps == sorted(set(steps)) and sum(steps)*p["seconds"] <= 20000)
    return p


def prompt(profile, seed, index):
    start = profile["vocabStart"]
    stop = start + profile["vocabSize"]
    count = profile["sharedPrefixTokens"]
    common, unique = random.Random(seed), random.Random(f"{seed}/{index}")
    return ([common.randrange(start, stop) for _ in range(count)] +
            [unique.randrange(start, stop) for _ in range(profile["inputTokens"]-count)])


def measure(stream, profile, elapsed_us):
    """Measure only complete visible streams. Never retain response text or token identifiers."""
    first, last, count, total, identity = None, None, 0, 0, None
    finished, metered = False, False
    for _ in range(20000):
        raw = stream.readline(262145)
        total += len(raw)
        check(raw and len(raw) <= 262144 and total <= 8388608)
        raw = raw.strip()
        if not raw or raw.startswith(b":"):
            continue
        check(raw.startswith(b"data:"))
        data = raw[5:].strip()
        at = elapsed_us()
        check(number(at) and (last is None or at >= last))
        if data == b"[DONE]":
            check(finished and metered and count == profile["outputTokens"] and first < last)
            return dict(ttftMs=math.ceil(first / 1000), tpotMs=math.ceil((last-first) / (1000*(count-1))),
                        terminalMs=math.ceil(at / 1000))
        frame = load(data)
        check("error" not in frame and frame["model"] == profile["model"])
        check(type(frame["id"]) is str and frame["id"] and identity in (None, frame["id"]))
        identity = frame["id"]
        choices = frame["choices"]
        check(isinstance(choices, list) and len(choices) <= 1)
        if choices:
            check(not finished)
            choice = choices[0]
            check(choice["index"] == 0 and type(choice["text"]) is str)
            if choice["text"]:
                tokens = choice["logprobs"]["tokens"]
                check(type(tokens) is list and tokens and all(type(t) is str and t for t in tokens))
                first = at if first is None else first
                count += len(tokens)
                last = at
            check(choice["finish_reason"] in (None, "stop", "length"))
            finished = choice["finish_reason"] is not None
        if frame.get("usage") is not None:
            usage = frame["usage"]
            check(finished and not metered and usage["prompt_tokens"] == profile["inputTokens"])
            check(usage["completion_tokens"] == count and not usage.get("completion_tokens_details", {}).get("reasoning_tokens"))
            metered = True
    raise ValueError("too-many-frames")


def report(run, start, end, points, source):
    p = validate(run)
    check(source in ("ISOLATED", "CPU_FIXTURE") and number(start) and number(end) and 0 < start < end)
    check(0 < len(points) <= len(p["steps"]))
    steps, qualified, invalid = [], None, False
    for rate, rows in zip(p["steps"], points):
        check(rows and len(rows) <= rate*p["seconds"])
        ok = 0
        for row in rows:
            if "error" in row:
                check(set(row) == {"error"} and row["error"] in ("overflow", "transport", "deadline"))
                invalid = True
                continue
            check(set(row) == {"ttftMs", "tpotMs", "terminalMs"})
            check(all(number(n) and n > 0 for n in row.values()) and row["terminalMs"] >= row["ttftMs"])
            ok += (row["ttftMs"] <= p["ttftMs"] and row["tpotMs"] <= p["tpotMs"]
                   and row["terminalMs"] <= p["deadlineMs"])
        passed = ok == rate*p["seconds"]
        step = dict(rps=rate, requests=rows, passed=passed, good=ok)
        steps.append(step)
        if not passed:
            check(len(steps) == len(points))
            break
        qualified = step
    else:
        check(len(steps) == len(p["steps"]))
    result = dict(run=run, start=start, end=end, origin=source, steps=steps, status="UNKNOWN")
    if qualified and not invalid:
        requests = qualified["requests"]
        result["status"] = "OBSERVED"
        result["measurement"] = dict(Key=p["key"], Incident=run["incident"], At=end, Holdout=run["holdout"],
            PredictedMS=p["predictedMs"], ActualMS=percentile([r["ttftMs"] for r in requests]),
            PredictedTPOT=p["predictedTPOT"], ActualTPOT=percentile([r["tpotMs"] for r in requests]),
            PredictedRPS=p["predictedRPS"], ActualRPS=qualified["rps"])
    result["digest"] = "sha256:" + hashlib.sha256(encode(result)).hexdigest()
    return result


def _one(p, uri, context, headers, tokens, scheduled):
    raw = encode(dict(model=p["model"], prompt=tokens, max_tokens=p["outputTokens"], temperature=0,
                      stream=True, stream_options={"include_usage": True}, logprobs=1, ignore_eos=True))
    sent = time.monotonic()
    timeout = p["deadlineMs"] / 1000-(sent-scheduled)
    if timeout <= 0:
        return dict(error="overflow")
    try:
        with request(uri, context, headers, "/v1/completions", timeout, raw) as response:
            confirm_runtime(p, response)
            check(response.headers.get_content_type() == "text/event-stream")
            value = measure(response, p, lambda:int((time.monotonic()-sent)*1000000))
        if time.monotonic()-scheduled > p["deadlineMs"] / 1000:
            return dict(error="deadline")
        return value
    except (OSError, KeyError, IndexError, TypeError, ValueError, AttributeError, RecursionError):
        return dict(error="transport")


def _step(p, rate, seed, offset, send):
    start = time.monotonic()
    rows, pending = [], []
    with ThreadPoolExecutor(max_workers=p["maxInFlight"]) as pool:
        for i in range(rate*p["seconds"]):
            at = start + i / rate
            time.sleep(max(0, at-time.monotonic()))
            while pending and pending[0].done():
                rows.append(pending.pop(0).result())
            if rows and "error" in rows[-1]:
                break
            if len(pending) == p["maxInFlight"] or time.monotonic()-at > 1 / rate:
                rows.append(dict(error="overflow"))
                break
            tokens = prompt(p, seed, offset + i)
            pending.append(pool.submit(_one, p, *send, tokens, at))
        rows.extend(f.result() for f in pending)
    if not any("error" in row for row in rows):
        time.sleep(max(0, start + p["seconds"]-time.monotonic()))
    return rows


def live(run, endpoint, credentials):
    p = validate(run)
    uri = origin(endpoint)
    context, headers = auth(credentials, "benchmark.token")
    headers.update({"Content-Type": "application/json", "Accept": "text/event-stream"})
    started = int(time.time())
    points = []
    offset = 0
    for rate in p["steps"]:
        rows = _step(p, rate, run["seed"], offset, (uri, context, headers))
        points.append(rows)
        offset += len(rows)
        if any("error" in r or r["ttftMs"] > p["ttftMs"] or r["tpotMs"] > p["tpotMs"]
               or r["terminalMs"] > p["deadlineMs"] for r in rows):
            break
    return report(run, started, math.ceil(time.time()), points, "ISOLATED")


def verified_reports(reports):
    """Check a serial isolated campaign, including every attempted load step."""
    check(1 <= len(reports) <= 1024)
    incidents, seeds = set(), set()
    previous = 0
    ordered = sorted(reports, key=lambda v: v["start"])
    for value in ordered:
        run = value["run"]
        if value["origin"] != "ISOLATED":
            raise Rejected("non-isolated")
        if value["status"] != "OBSERVED":
            raise Rejected("incomplete-ramp")
        if run["seed"] in seeds or run["incident"] in incidents:
            raise Rejected("duplicate-incident")
        if value["start"] < previous:
            raise Rejected("overlapping-ramps")
        points = [step["requests"] for step in value["steps"]]
        rebuilt = report(run, value["start"], value["end"], points, "ISOLATED")
        # JSON boolean and numeric fields must not compare equal via Python's True == 1.
        check(encode(value) == encode(rebuilt))
        seconds = run["profile"]["seconds"]
        gaps = run["profile"]["outputTokens"] - 1
        # TPOT is rounded up. Even its lower endpoint must fit before the terminal frame.
        if value["end"] - value["start"] < seconds * len(points) or any(
                r["terminalMs"] < r["ttftMs"] + (r["tpotMs"] - 1) * gaps for rows in points for r in rows):
            raise Rejected("invalid-timing")
        check(all(len(s["requests"]) == s["rps"] * seconds for s in rebuilt["steps"]))
        previous = value["end"]
        seeds.add(run["seed"])
        incidents.add(run["incident"])
    return ordered


def combine(reports):
    """Return input fields for /v1/insights/jobs. Never submit or publish calibration."""
    ordered = verified_reports(reports)
    profile = ordered[0]["run"]["profile"]
    check(all(v["run"]["profile"] == profile for v in ordered))
    measures = [v["measurement"] for v in ordered]
    train = [v for v in measures if not v["Holdout"]]
    holdout = [v for v in measures if v["Holdout"]]
    check(len(train) >= 3 and holdout and train[-1]["At"] < holdout[0]["At"])
    margin = fit(dict(incident=v["Incident"], split="holdout" if v["Holdout"] else "calibration",
                      predicted=v["PredictedRPS"], measured=v["ActualRPS"]) for v in measures)
    return dict(MeasurementSource=profile["source"], Measurements=measures, offlineMargin=margin)
