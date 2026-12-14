"""Exercise actual isolated POSIX-backed S3 and Kafka KRaft, including lost receipt recovery."""
from contextlib import contextmanager, ExitStack
import argparse
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from workers.export import Queue, activity
from workers.export_targets import Publisher, insert_path
from workers.evidence import encode
from workers.telemetry import check


def address():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return "127.0.0.1:" + str(s.getsockname()[1])


def credentials(folder):
    folder.mkdir()
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=folder, check=True, capture_output=True, timeout=10)
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=local-ca",
            "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout", "ca.key", "-out", "ca.crt")
    for role in ["server", "tls"]:
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
                "-keyout", role+".key", "-out", role+".csr")
        (folder / "ext").write_text("subjectAltName=IP:127.0.0.1\nextendedKeyUsage=clientAuth,serverAuth\n")
        openssl("x509", "-req", "-in", role+".csr", "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial",
                "-days", "1", "-extfile", "ext", "-out", role+".crt")


@contextmanager
def service(root, command, env, endpoint):
    with tempfile.TemporaryFile() as log:
        process = subprocess.Popen(command, cwd=root, env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        try:
            for _ in range(240):
                if process.poll() is not None:
                    raise RuntimeError("local test service did not start")
                try:
                    with socket.create_connection(("127.0.0.1", int(endpoint.split(":")[1])), timeout=0.3):
                        break
                except OSError:
                    time.sleep(.1)
            else:
                raise TimeoutError("local test service not listening")
            yield
        finally:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def s3(root, env):
    directory = root / "s3"
    credentials(directory)
    endpoint = address()
    (root / "store/archive").mkdir(parents=True)
    access, secret = secrets.token_hex(10), secrets.token_hex(24)
    (directory / "access").write_text(access)
    (directory / "secret").write_text(secret)
    server = [shutil.which("versitygw") or "versitygw", "--port", endpoint, "--cert", directory / "server.crt",
              "--key", directory / "server.key", "posix", "--fsync", str(root / "store")]
    private = dict(env, ROOT_ACCESS_KEY_ID=access, ROOT_SECRET_ACCESS_KEY=secret)
    target = dict(bucket="archive", region="us-east-1", endpoint="https://" + endpoint)
    return target, lambda:service(root, server, private, endpoint)


def kafka(root, env):
    from confluent_kafka.admin import AdminClient, NewTopic
    d = root / "kafka"
    credentials(d)
    (d / "server.pem").write_bytes((d / "server.key").read_bytes() + (d / "server.crt").read_bytes())
    broker, controller = address(), address()
    check(broker != controller)
    settings = root / "kafka.properties"
    settings.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers={controller}
listeners=SSL://{broker},CONTROLLER://{controller}
advertised.listeners=SSL://{broker}
listener.security.protocol.map=SSL:SSL,CONTROLLER:PLAINTEXT
inter.broker.listener.name=SSL
controller.listener.names=CONTROLLER
ssl.client.auth=required
ssl.keystore.type=PEM
ssl.keystore.location={d}/server.pem
ssl.truststore.type=PEM
ssl.truststore.location={d}/ca.crt
log.dirs={root}/kraft
auto.create.topics.enable=false
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
""")
    def storage(*args):
        return subprocess.run(["kafka-storage", *args], cwd=root, env=env, check=True, text=True,
                              capture_output=True, timeout=25).stdout.strip()
    storage("format", "--standalone", "-t", storage("random-uuid"), "-c", settings)
    command = ["kafka-server-start", settings]
    connection = {"bootstrap.servers": broker, "security.protocol": "ssl", "ssl.ca.location": str(d / "ca.crt"),
                  "ssl.certificate.location": str(d / "tls.crt"), "ssl.key.location": str(d / "tls.key"), "log_level": 0}
    target = dict(topic="events", brokers=[broker])
    with service(root, command, env, broker):
        admin = AdminClient(connection)
        jobs = admin.create_topics([NewTopic(target["topic"], 1, 1)], request_timeout=12)
        jobs[target["topic"]].result(15)
        del admin
    return target, lambda:service(root, command, env, broker), connection


def consume(connection, rows):
    from confluent_kafka import Consumer, TopicPartition
    client = Consumer(dict(connection, **{"group.id": "local-check", "enable.auto.commit": False}))
    try:
        client.assign([TopicPartition("events", 0, 0)])
        messages = client.consume(len(rows), timeout=12)
        check(len(messages) == len(rows))
        versions = {}
        for i, (message, expected) in enumerate(zip(messages, rows)):
            check(message.error() is None and message.offset() == i)
            check(message.key() == expected["event_id"].encode() and message.value() == encode(expected))
            value = json.loads(message.value())
            key = (value["tenant"], value["scope"], value["kind"], value["event_id"])
            if key not in versions or versions[key]["version"] < value["version"]:
                versions[key] = value
        check(len(versions) == 1)
        terminal, = versions.values()
        check(terminal["version"] == 2 and json.loads(terminal["payload"])["Status"] == 201)
        check(client.get_watermark_offsets(TopicPartition("events", 0), timeout=4) == (0, len(rows)))
    finally:
        client.close()


def clickhouse(root, raw):
    """Exercise the real embedded engine with a loopback adapter restricted to this one known input."""
    from chdb import session
    d = root / "clickhouse"
    credentials(d)
    endpoint = address()
    (d / "user").write_text("writer")
    password = secrets.token_hex(24)
    (d / "password").write_text(password)
    backend = str(root / "db")
    ddl = Path(__file__).resolve().parents[1] / "examples/site/exports.sql"
    table = "analytics.infershift"
    with session.Session(backend) as db:
        db.query(ddl.read_text())
        version = str(db.query("SELECT version()", "TSV")).strip()

    class Insert(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            if (self.path != insert_path(table, raw) or self.headers.get("X-ClickHouse-User") != "writer"
                    or self.headers.get("X-ClickHouse-Key") != password
                    or self.headers.get("Content-Length") != str(len(raw))
                    or self.rfile.read(len(raw)) != raw):
                return self.send_error(403)
            with session.Session(backend) as db:
                db.query(f"INSERT INTO {table} FORMAT JSONEachRow\n" + raw.decode())
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

    @contextmanager
    def start():
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(d / "server.crt", d / "server.key")
        with HTTPServer(("127.0.0.1", int(endpoint.split(":")[1])), Insert) as server:
            server.socket = context.wrap_socket(server.socket, server_side=True)
            thread = threading.Thread(target=server.serve_forever, args=(.025,))
            thread.start()
            try:
                yield
            finally:
                server.shutdown()
                thread.join(3)
                check(not thread.is_alive())
        with session.Session(backend) as db:
            value = db.query(f"SELECT count(),max(version),max(JSONExtractUInt(payload,'Status')) FROM {table} FINAL", "TSV")
            check(str(value).strip() == "1\t2\t201")
    return dict(endpoint="https://" + endpoint, table=table), start, version


def verify(root, kinds):
    env = dict(PATH=os.environ["PATH"], HOME=str(root), LOG_DIR=str(root / "logs"), TMPDIR=str(root),
               KAFKA_HEAP_OPTS="-Xms192m -Xmx384m")
    if "JAVA_HOME" in os.environ:
        env["JAVA_HOME"] = os.environ["JAVA_HOME"]
    config = dict(tenant="test", scope="ai", targets={})
    targets = config["targets"]
    services = []
    if "s3" in kinds:
        targets["s3"], start = s3(root, env)
        services.append(start)
    if "kafka" in kinds:
        targets["kafka"], start, connection = kafka(root, env)
        services.append(start)
    key = secrets.token_bytes(32)
    tx = dict(Trace="a"*32, Span="b"*32, RequestID="local", Actor="observer", Role="sre", Method="POST",
              Path="/test", At=100, DurationMS=1, Status=201)
    rows = [activity(config, key, dict(tx, Status=n)) for n in (0, 201)]
    raw = b"".join(encode(row) + b"\n" for row in rows)
    results = {}
    if "clickhouse" in kinds:
        targets["clickhouse"], start, version = clickhouse(root, raw)
        services.append(start)
        results.update(embeddedClickHouse=version, httpAdapter="test-only", finalRows=1, finalStatus=201)
    publish = Publisher(config, root)
    errors = []
    def lost(*args):
        try:
            publish(*args)
        except Exception as exc:
            errors.append(exc)
            raise
        raise ConnectionResetError("simulated failure after confirmed write")
    for i in range(2):
        with ExitStack() as stack:
            for start in services:
                stack.enter_context(start())
            with Queue(root / "outbox", config, key) as queue:
                queue.stage(rows)
                queue.flush(lost if not i else publish, 100 + i*10)
                if errors:
                    raise errors[0]
                check(queue.status()["counts"] == {"sent" if i else "pending":len(services)})
                if not i:
                    check(all(job["receipt"] == "ConnectionResetError" for job in queue.status()["jobs"]))
                else:
                    queue.stage(rows)
                    queue.flush(publish, 150)
                    check(queue.status()["counts"] == {"sent":len(services)})
            if "s3" in kinds:
                path = root / "store/archive/test/ai" / (hashlib.sha256(raw).hexdigest() + ".jsonl")
                check(path.read_bytes() == raw)
                check(len(list(path.parent.glob("*.jsonl"))) == 1)
                if i:
                    check(path.stat().st_mtime_ns == stamp)
                    (root / "s3/secret").write_text(secrets.token_hex(24))
                    try:
                        publish("s3", rows, None)
                    except (ValueError, OSError):
                        pass
                    else:
                        raise RuntimeError("invalid credentials accepted")
                else:
                    stamp = path.stat().st_mtime_ns
            if "kafka" in kinds:
                consume(connection, rows * (i+1))
    if "s3" in kinds:
        results.update(objects=1, wrongSignatureRejected=True, replayOverwritten=False)
    if "kafka" in kinds:
        results.update(kafkaRecords=4, kafkaDistinctEvents=1, kafkaFinalStatus=201)
    print(json.dumps(dict(restart=True, targets=sorted(targets), versions=[1, 2], **results)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("targets", nargs="+", choices=("s3", "kafka", "clickhouse"))
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as tmp:
        verify(Path(tmp).resolve(), set(parser.parse_args().targets))
