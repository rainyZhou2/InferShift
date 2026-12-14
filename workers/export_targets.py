"""HTTPS publishers for optional analytical copies. Credentials never enter the durable queue."""
from datetime import datetime, timezone
import hashlib
import hmac
import re
import ssl
from urllib.parse import urlencode

from workers.evidence import encode
from workers.site_transport import auth, origin, request
from workers.telemetry import check, load, number


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def signed(method, host, path, region, access, secret, stamp, data, extra):
    """AWS Signature V4 for a path-style S3 object, with an empty query and signed payload."""
    headers = {"host": host, "x-amz-date": stamp, "x-amz-content-sha256": _sha(data), **extra}
    names = ";".join(sorted(headers))
    canonical = "".join(f"{k}:{headers[k]}\n" for k in sorted(headers))
    content = "\n".join([method, path, "", canonical, names, _sha(data)])
    scope = [stamp[:8], region, "s3", "aws4_request"]
    key = ("AWS4" + secret).encode()
    for part in scope:
        key = hmac.digest(key, part.encode(), "sha256")
    algorithm = "AWS4-HMAC-SHA256"
    text = "\n".join([algorithm, stamp, "/".join(scope), _sha(content.encode())])
    signature = hmac.digest(key, text.encode(), "sha256").hex()
    headers["Authorization"] = (f"{algorithm} Credential={access}/{'/'.join(scope)}, "
                                f"SignedHeaders={names}, Signature={signature}")
    return headers


def _read(path):
    value = path.read_text().strip()
    check(re.fullmatch(r"[!-~]{1,8192}", value))
    return value


def fetch(uri, context, headers, path, body=None, *, method=None, allowed=(200,), maximum=1048576):
    with request(uri, context, headers, path, 5, body, method=method, allowed=allowed) as response:
        size = response.length
        check(response.chunked or size is not None)
        data = response.read(maximum + 1)
        check(len(data) <= maximum and (size is None or len(data) == size))
        return data


def _s3(target, folder, uri, tenant, scope, raw):
    context = ssl.create_default_context(cafile=folder / "ca.crt")
    access, secret = _read(folder / "access"), _read(folder / "secret")
    check(re.fullmatch("[A-Za-z0-9]+", access))
    path = f"/{target['bucket']}/{tenant}/{scope}/{_sha(raw)}.jsonl"
    security = {}
    if (folder / "session").exists():
        security["x-amz-security-token"] = _read(folder / "session")

    def call(method, body, extra, allowed):
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        headers = signed(method, uri.netloc, path, target["region"], access, secret, stamp, body or b"", dict(security, **extra))
        return fetch(uri, context, headers, path, body, method=method, allowed=allowed)

    call("PUT", raw, {"if-none-match": "*"}, (200, 412))
    check(call("GET", None, {}, (200,)) == raw)
    return dict(digest=_sha(raw), verified=True)


def _kafka(target, folder, uri, rows):
    context, headers = auth(folder, "token")
    headers.update({"Content-Type": "application/vnd.kafka.json.v2+json", "Accept": "application/vnd.kafka.v2+json"})
    body = encode(dict(records=[dict(key=r["event_id"], value=r) for r in rows]))
    result = load(fetch(uri, context, headers, "/topics/" + target["topic"], body))
    offsets = result["offsets"]
    check(isinstance(offsets, list) and len(offsets) == len(rows))
    seen = set()
    for offset in offsets:
        check(type(offset) is dict and not offset.get("error") and not offset.get("error_code"))
        check(number(offset["partition"]) and number(offset["offset"]))
        seen.add((offset["partition"], offset["offset"]))
    check(len(seen) == len(rows))
    return dict(offsets=sorted(seen))


def _native_kafka(target, folder, rows):
    """Require broker mTLS and confirmation of each delivery before acknowledging this batch."""
    try:
        from confluent_kafka import Producer, KafkaException
    except ImportError as exc:
        raise OSError("native-kafka-client-unavailable") from exc
    paths = [folder / name for name in ("ca.crt", "tls.crt", "tls.key")]
    check(all(p.is_file() for p in paths))
    receipts = {}

    def received(error, message):
        if error is None and message.topic() == target["topic"]:
            records = (message.partition(), message.offset())
            if all(number(x) for x in records):
                receipts[records] = message.key()

    try:
        producer = Producer({"bootstrap.servers": ",".join(target["brokers"]),
                             "security.protocol": "ssl", "ssl.endpoint.identification.algorithm": "https",
                             "ssl.ca.location": str(paths[0]), "ssl.certificate.location": str(paths[1]),
                             "ssl.key.location": str(paths[2]), "enable.idempotence": True, "acks": "all",
                             "allow.auto.create.topics": False, "queue.buffering.max.messages": 64,
                             "message.timeout.ms": 8000, "socket.timeout.ms": 5000, "log_level": 0})
        for row in rows:
            producer.produce(target["topic"], key=row["event_id"].encode(), value=encode(row), on_delivery=received)
        check(producer.flush(9) == 0)
    except (KafkaException, BufferError, RuntimeError) as exc:
        raise OSError("native-kafka-delivery-unconfirmed") from exc
    check(len(receipts) == len(rows))
    check(sorted(receipts.values()) == sorted(row["event_id"].encode() for row in rows))
    return dict(offsets=sorted(receipts))


def insert_path(table, raw):
    query = f"INSERT INTO {table} FORMAT JSONEachRow"
    return "/?" + urlencode(dict(query=query, wait_end_of_query=1, async_insert=0, insert_deduplication_token=_sha(raw)))


def _clickhouse(target, folder, uri, raw):
    context = ssl.create_default_context(cafile=folder / "ca.crt")
    headers = {"X-ClickHouse-User": _read(folder / "user"), "X-ClickHouse-Key": _read(folder / "password"),
               "Content-Type": "application/x-ndjson"}
    path = insert_path(target["table"], raw)
    check(not fetch(uri, context, headers, path, raw).strip())
    return dict(digest=_sha(raw))


class Publisher:
    def __init__(self, config, credentials):
        self.config = config
        self.credentials = credentials

    def __call__(self, kind, rows, revision):
        check(revision is None and kind in {"s3", "kafka", "clickhouse"} and 1 <= len(rows) <= 64)
        target = self.config["targets"][kind]
        tenant, scope = self.config["tenant"], self.config["scope"]
        check(all((r["tenant"], r["scope"]) == (tenant, scope) for r in rows))
        folder = self.credentials / kind
        if kind == "kafka" and "brokers" in target:
            return _native_kafka(target, folder, rows)
        uri = origin(target["endpoint"])
        if kind == "kafka":
            return _kafka(target, folder, uri, rows)
        raw = b"".join(encode(r) + b"\n" for r in rows)
        if kind == "s3":
            return _s3(target, folder, uri, tenant, scope, raw)
        return _clickhouse(target, folder, uri, raw)
