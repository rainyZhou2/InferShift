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


LIMITS = dict(seconds=3600, maxInFlight=128, deadlineMs=60000, ttftMs=60000, tpotMs=60000,
              inputTokens=65536, outputTokens=4096, vocabStart=2**31, vocabSize=2**31,
              predictedMs=60000, predictedTPOT=60000, predictedRPS=10000000)
# Keep accepting historical overflow reports. No client error can establish capacity.
REQUEST_ERRORS = {"overflow", "transport", "deadline", "inflight-limit", "schedule-lag",
                  "dispatch-timeout", "invalid-stream", "usage-mismatch", "turn-overlap", "deployment-changed"}


class Rejected(ValueError):
    """Stable reason code when a measurement cannot be used for calibration."""


class UsageMismatch(ValueError):
    """Engine accounting disagrees with the delivered stream."""


def validate(run):
    check(set(run) == {"profile", "incident", "holdout", "seed"} and ID.fullmatch(run["incident"]))
    check(type(run["holdout"]) is bool and number(run["seed"]))
    return validate_profile(run["profile"])


def validate_profile(p):
    runtime_headers(p)
    if "maxBatch" in p:
        check(number(p["maxBatch"]) and 0 < p["maxBatch"] <= 20000)
    if "requireEngineIdentity" in p:
        check(p["requireEngineIdentity"] is True and "runtime" in p)
    optional = {"runtime", "maxBatch", "workload", "requireEngineIdentity"}
    check(set(p) - optional == set(LIMITS) | {"key", "source", "model", "engine", "version", "steps",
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
    check(p["seconds"] <= 180 or len(steps) == 1)
    check(steps == sorted(set(steps)) and sum(steps)*p["seconds"] <= 20000)
    if "workload" in p:
        sessions = p["workload"]
        check(type(sessions) is list and 1 <= len(sessions) <= 64)
        for turns in sessions:
            check(type(turns) is list and 1 <= len(turns) <= 64)
            check(all(number(n) and n > 0 for n in turns) and turns[0] >= p["sharedPrefixTokens"])
            check(all(b > a + p["outputTokens"] for a, b in zip(turns, turns[1:])))
        cycle = sum(map(len, sessions))
        check(cycle <= 64 and max(t[-1] for t in sessions) == p["inputTokens"])
        check(all(rate*p["seconds"] % cycle == 0 for rate in steps))
    return p


def workload(p):
    """One complete scheduling cycle of (input tokens, turn index, needs continuation)."""
    return [(size, i, i+1 < len(turns)) for turns in p.get("workload", [[p["inputTokens"]]])
            for i, size in enumerate(turns)]


def prompt(profile, seed, index):
    start = profile["vocabStart"]
    stop = start + profile["vocabSize"]
    count = profile["sharedPrefixTokens"]
    common, unique = random.Random(seed), random.Random(f"{seed}/{index}")
    return ([common.randrange(start, stop) for _ in range(count)] +
            [unique.randrange(start, stop) for _ in range(profile["inputTokens"]-count)])


def _fragment_offset(choice, tokens):
    ids, offsets = choice.get("token_ids"), choice["logprobs"].get("text_offset")
    check(type(ids) is list and len(ids) == len(tokens) == 1 and number(ids[0]))
    check(type(offsets) is list and len(offsets) == 1 and number(offsets[0]))
    return offsets[0]


def measure(stream, profile, elapsed_us, continuation=None):
    """Return only metrics. Pass verified output IDs in memory to the next turn if requested."""
    first, last, count, total, identity = None, None, 0, 0, None
    buffered, pending = 0, None
    finished, metered = False, False
    cached, generated = None, []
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
            check(finished and metered and pending is None and count >= 2 and first < last)
            result = dict(ttftMs=math.ceil(first / 1000), tpotMs=math.ceil((last-first) / (1000*(count-1))),
                          terminalMs=math.ceil(at / 1000))
            if buffered:
                result["bufferedTokens"] = buffered
            if cached is not None:
                result["cachedTokens"] = cached
            if continuation is not None:
                check(len(generated) == profile["outputTokens"])
                continuation.extend(generated)
            return result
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
            tokens = (choice.get("logprobs") or {}).get("tokens")
            if choice["text"] or tokens:
                check(type(tokens) is list and tokens and all(type(t) is str and t for t in tokens))
                if continuation is not None:
                    ids = choice.get("token_ids")
                    check(type(ids) is list and len(ids) == len(tokens) and all(number(n) and n < 2**31 for n in ids))
                    generated.extend(ids)
            if choice["text"]:
                if pending is not None:
                    offset, prefix = pending
                    check(_fragment_offset(choice, tokens) == offset)
                    check(choice["text"].startswith(prefix) and len(choice["text"]) > len(prefix))
                    check(tokens[0].startswith("\ufffd") or choice["text"][len(prefix)] == "\ufffd")
                    pending = None
                first = at if first is None else first
                count += len(tokens)
                last = at
            elif tokens:
                # vLLM can hold a partial UTF-8 character until a later decoding step.
                # Debit usage only. An empty delta earns no visible throughput.
                check(profile["engine"] == "vllm" and tokens[0].endswith("\ufffd") and choice["finish_reason"] is None)
                offset = _fragment_offset(choice, tokens)
                if pending is None:
                    pending = (offset, tokens[0].rstrip("\ufffd"))
                else:
                    check(pending[0] == offset and tokens[0] == "\ufffd")
                buffered += 1
            else:
                check(not choice.get("token_ids"))
            check(choice["finish_reason"] in (None, "stop", "length"))
            finished = choice["finish_reason"] is not None
        if frame.get("usage") is not None:
            usage = frame["usage"]
            check(finished and not metered and pending is None)
            details = usage.get("completion_tokens_details")
            check(details is None or type(details) is dict)
            prompt_details = usage.get("prompt_tokens_details")
            check(prompt_details is None or type(prompt_details) is dict)
            cached = (prompt_details or {}).get("cached_tokens")
            if cached is not None and not (number(cached) and cached <= profile["inputTokens"]):
                raise UsageMismatch()
            if (not number(usage.get("prompt_tokens")) or usage["prompt_tokens"] != profile["inputTokens"]
                    or not number(usage.get("completion_tokens"))
                    or usage["completion_tokens"] != count + buffered or count + buffered != profile["outputTokens"]
                    or (details or {}).get("reasoning_tokens")):
                raise UsageMismatch()
            metered = True
    raise ValueError("too-many-frames")


def report(run, start, end, points, source):
    p = validate(run)
    check(source in ("ISOLATED", "CPU_FIXTURE") and number(start) and number(end) and 0 < start < end)
    check(0 < len(points) <= len(p["steps"]))
    steps, qualified, invalid = [], None, False
    cycle = workload(p)
    for rate, rows in zip(p["steps"], points):
        check(rows and len(rows) <= rate*p["seconds"])
        ok = 0
        for i, row in enumerate(rows):
            if "error" in row:
                check(set(row) == {"error"} and row["error"] in REQUEST_ERRORS)
                invalid = True
                continue
            check(set(row) - {"bufferedTokens", "cachedTokens"} == {"ttftMs", "tpotMs", "terminalMs"})
            if "cachedTokens" in row:
                check(number(row["cachedTokens"]) and row["cachedTokens"] <= cycle[i % len(cycle)][0])
            if "bufferedTokens" in row:
                check(p["engine"] == "vllm" and number(row["bufferedTokens"])
                      and 0 < row["bufferedTokens"] <= p["outputTokens"] - 2)
            check(all(number(row[k]) and row[k] > 0 for k in ("ttftMs", "tpotMs", "terminalMs"))
                  and row["terminalMs"] >= row["ttftMs"])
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


def generation_payload(p, tokens):
    extra = dict(skip_special_tokens=False, return_token_ids=True) if p["engine"] == "vllm" else {}
    return encode(dict(model=p["model"], prompt=tokens, max_tokens=p["outputTokens"], temperature=0,
                       stream=True, stream_options={"include_usage": True}, logprobs=1, ignore_eos=True, **extra))


def _one(p, uri, context, headers, tokens, scheduled, continuation=None):
    raw = generation_payload(p, tokens)
    sent = time.monotonic()
    timeout = p["deadlineMs"] / 1000-(sent-scheduled)
    if timeout <= 0:
        return dict(error="dispatch-timeout")
    try:
        with request(uri, context, headers, "/v1/completions", timeout, raw) as response:
            if p.get("requireEngineIdentity"):
                expected = {**runtime_headers(p), "X-Inference-Engine": p["engine"], "X-Engine-Version": p["version"]}
                if any(response.headers.get_all(k) != [v] for k, v in expected.items()):
                    return dict(error="deployment-changed")
            else:
                confirm_runtime(p, response)
            check(response.headers.get_content_type() == "text/event-stream")
            try:
                value = measure(response, p, lambda:int((time.monotonic()-sent)*1000000), continuation)
            except UsageMismatch:
                return dict(error="usage-mismatch")
            except (KeyError, IndexError, TypeError, ValueError, AttributeError, RecursionError):
                return dict(error="invalid-stream")
        if time.monotonic()-scheduled > p["deadlineMs"] / 1000:
            return dict(error="deadline")
        return value
    except (OSError, KeyError, IndexError, TypeError, ValueError, AttributeError, RecursionError):
        return dict(error="transport")


def _step(p, rate, seed, offset, send):
    rows, pending = [], {}
    cycle = workload(p)
    previous, generated = [], None
    with ThreadPoolExecutor(max_workers=p["maxInFlight"]) as pool:
        start = time.monotonic()
        for i in range(rate*p["seconds"]):
            at = start + i / rate
            time.sleep(max(0, at-time.monotonic()))
            # Free every completed slot. Keep the original request index for replay.
            failed = False
            for index, future in list(pending.items()):
                if future.done():
                    rows[index] = future.result()
                    del pending[index]
                    failed |= "error" in rows[index]
            if failed:
                break
            if len(pending) == p["maxInFlight"]:
                rows.append(dict(error="inflight-limit"))
                break
            if time.monotonic()-at > 1 / rate:
                rows.append(dict(error="schedule-lag"))
                break
            size, turn, continues = cycle[i % len(cycle)]
            if turn and i-1 in pending:
                rows.append(dict(error="turn-overlap"))
                break
            request_profile = dict(p, inputTokens=size)
            tokens = prompt(request_profile, seed, offset + i)
            if turn:
                tokens[:len(previous)+len(generated)] = previous + generated
            previous, generated = tokens, [] if continues else None
            rows.append(None)
            pending[i] = pool.submit(_one, request_profile, *send, tokens, at, generated)
        for index, future in pending.items():
            rows[index] = future.result()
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


def verified_reports(reports, *, include_slo_failures=False):
    """Check a serial isolated campaign, including every attempted load step."""
    check(1 <= len(reports) <= 1024)
    incidents, seeds = set(), set()
    previous = 0
    ordered = sorted(reports, key=lambda v: v["start"])
    for value in ordered:
        run = value["run"]
        if value["origin"] != "ISOLATED":
            raise Rejected("non-isolated")
        if value["status"] != "OBSERVED" and not include_slo_failures:
            raise Rejected("incomplete-ramp")
        if run["seed"] in seeds or run["incident"] in incidents:
            raise Rejected("duplicate-incident")
        if value["start"] < previous:
            raise Rejected("overlapping-ramps")
        points = [step["requests"] for step in value["steps"]]
        rebuilt = report(run, value["start"], value["end"], points, "ISOLATED")
        # JSON boolean and numeric fields must not compare equal via Python's True == 1.
        check(encode(value) == encode(rebuilt))
        if any(r.get("error") == "deployment-changed" for rows in points for r in rows):
            raise Rejected("deployment-changed")
        if any("error" in r for rows in points for r in rows):
            raise Rejected("incomplete-ramp")
        seconds = run["profile"]["seconds"]
        gaps = run["profile"]["outputTokens"] - 1
        # TPOT is rounded up. Even its lower endpoint must fit before the terminal frame.
        if value["end"] - value["start"] < seconds * len(points) or any(
                r["terminalMs"] < r["ttftMs"] + (r["tpotMs"] - 1) * (gaps - r.get("bufferedTokens", 0))
                for rows in points for r in rows):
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
