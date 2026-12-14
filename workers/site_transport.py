from contextlib import contextmanager
import http.client
import re
import socket
import ssl
import threading
from urllib.parse import urlsplit

from workers.telemetry import check, number


def runtime_headers(target):
    if "runtime" not in target:
        return {}
    runtime = target["runtime"]
    check(set(runtime) == {"version", "revision", "tokenizerDigest", "templateDigest"})
    check(number(runtime["revision"]) and runtime["revision"] > 0)
    check(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._/-]{0,127}", runtime["version"]))
    check(all(re.fullmatch("sha256:[0-9a-f]{64}", runtime[k]) for k in ("tokenizerDigest", "templateDigest")))
    return {"X-Model-Version": runtime["version"], "X-Deployment-Revision": str(runtime["revision"]),
            "X-Tokenizer-Digest": runtime["tokenizerDigest"], "X-Chat-Template-Digest": runtime["templateDigest"]}


def confirm_runtime(target, response):
    check(all(response.headers.get_all(k) == [v] for k, v in runtime_headers(target).items()))


def origin(endpoint):
    uri = urlsplit(endpoint)
    check(uri.scheme == "https" and uri.hostname and uri.username is None
          and endpoint == "https://" + uri.netloc and "\\" not in endpoint)
    return uri


def auth(directory, token_name):
    token = (directory / token_name).read_text().strip()
    check(re.fullmatch(r"[A-Za-z0-9_.~+/=-]{1,8192}", token))
    context = ssl.create_default_context(cafile=directory / "ca.crt")
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    return context, {"Authorization": "Bearer " + token}


@contextmanager
def request(uri, context, headers, path, timeout, body=None, *, method=None, allowed=(200,)):
    """HTTPS only, no proxy, redirect or replay. Bound complete response as well as idle reads."""
    conn = http.client.HTTPSConnection(uri.hostname, uri.port, context=context, timeout=timeout)
    timer = None
    try:
        conn.connect()
        sock = conn.sock

        def expire():
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        timer = threading.Timer(timeout, expire)
        timer.daemon = True
        timer.start()
        conn.request(method or ("GET" if body is None else "POST"), path, body, headers)
        with conn.getresponse() as response:
            check(response.status in allowed and not response.getheader("Content-Encoding"))
            yield response
    except http.client.HTTPException as exc:
        raise OSError("incomplete-response") from exc
    finally:
        if timer is not None:
            timer.cancel()
            timer.join()
        conn.close()
