"""Verify a pinned OCI image and separately staged model files without extracting layers."""
import argparse
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
import sys


OCI = "application/vnd.oci.image."
MANIFEST = OCI + "manifest.v1+json"
CONFIG = OCI + "config.v1+json"
TAR = OCI + "layer.v1.tar"
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
IMAGE = re.compile(r"[a-z0-9]+([.-][a-z0-9]+)*(:[0-9]{1,5})?(/[a-z0-9]+([._-][a-z0-9]+)*)+@sha256:[0-9a-f]{64}")
BINDINGS = {
    "INFERSHIFT_MODEL": "Model", "INFERSHIFT_MODEL_VERSION": "Version", "INFERSHIFT_ENGINE": "Engine",
    "INFERSHIFT_RUNTIME_VERSION": "RuntimeVersion", "INFERSHIFT_WEIGHTS_DIGEST": "WeightsDigest",
    "INFERSHIFT_TOKENIZER_DIGEST": "TokenizerDigest",
}
JSON_LIMIT = 8 << 20


class Invalid(ValueError):
    pass


def require(ok, code):
    if not ok:
        raise Invalid(code)


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate-key")
    return result


def invalid_number(_):
    raise Invalid("invalid-number")


@contextmanager
def directory(path, parent=None):
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


def read_file(parent, name, *, metadata=False, expected=None, size=None):
    """Hash the same regular file we parse, retaining only bounded JSON in memory."""
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1, "unsafe-file")
        require(0 < before.st_size < 2**53 and (not metadata or before.st_size <= JSON_LIMIT), "invalid-size")
        require(size is None or size == before.st_size, "size-mismatch")
        checksum, raw, remaining = sha256(), bytearray(), before.st_size
        while remaining:
            block = stream.read(min(1 << 20, remaining))
            require(block, "truncated-file")
            checksum.update(block)
            remaining -= len(block)
            if metadata:
                raw.extend(block)
        for after in (os.fstat(fd), os.stat(name, dir_fd=parent, follow_symlinks=False)):
            require(os.path.samestat(before, after) and before.st_size == after.st_size
                    and before.st_mtime_ns == after.st_mtime_ns and before.st_ctime_ns == after.st_ctime_ns,
                    "file-changed")
    actual = "sha256:" + checksum.hexdigest()
    require(expected is None or actual == expected, "digest-mismatch")
    data = None
    if metadata:
        data = json.loads(raw.decode("utf-8"), object_pairs_hook=unique, parse_constant=invalid_number)
        require(isinstance(data, dict), "invalid-json")
    return data, actual, before.st_size


def descriptor(value, media):
    require(isinstance(value, dict) and set(value) <= {"digest", "size", "mediaType", "annotations", "platform"},
            "invalid-descriptor")
    require(value["mediaType"] in media and DIGEST.fullmatch(value["digest"]), "invalid-descriptor")
    require(type(value["size"]) is int and 0 < value["size"] < 2**53, "invalid-size")
    return {k: value[k] for k in ("digest", "size", "mediaType")}


def document(value, media):
    require(type(value["schemaVersion"]) is int and value["schemaVersion"] == 2
            and value.get("mediaType", media) == media and "subject" not in value and "artifactType" not in value,
            "invalid-oci-document")


def image_config(root, pin):
    layout, _, _ = read_file(root, "oci-layout", metadata=True)
    require(layout == {"imageLayoutVersion": "1.0.0"}, "invalid-layout")
    index, index_digest, _ = read_file(root, "index.json", metadata=True)
    document(index, OCI+"index.v1+json")
    entries = index["manifests"]
    require(isinstance(entries, list) and 1 <= len(entries) <= 1024, "invalid-index")
    matches = [entry for entry in entries if descriptor(entry, {MANIFEST})["digest"] == pin]
    require(len(matches) == 1, "manifest-not-unique")
    manifest = descriptor(matches[0], {MANIFEST})
    seen = {index_digest}

    with directory("blobs", root) as blobs, directory("sha256", blobs) as base:
        def verify_blob(item, metadata=False):
            digest = item["digest"]
            require(digest not in seen, "repeated-reference")
            seen.add(digest)
            return read_file(base, digest[7:], metadata=metadata, expected=digest, size=item["size"])[0]

        body = verify_blob(manifest, metadata=True)
        document(body, MANIFEST)
        config = descriptor(body["config"], {CONFIG})
        cfg = verify_blob(config, metadata=True)
        for key in ("os", "architecture"):
            require(re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,63}", cfg[key]), "invalid-platform")
            if "platform" in matches[0]:
                require(matches[0]["platform"].get(key) == cfg[key], "platform-mismatch")
        require(isinstance(body["layers"], list) and 1 <= len(body["layers"]) <= 1024, "invalid-layers")
        layers = [descriptor(v, {TAR, TAR+"+gzip", TAR+"+zstd"}) for v in body["layers"]]
        rootfs = cfg["rootfs"]
        ids = rootfs["diff_ids"]
        require(rootfs["type"] == "layers" and isinstance(ids, list) and len(ids) == len(layers), "invalid-rootfs")
        for layer, diff_id in zip(layers, ids):
            # Compressed diff IDs describe uncompressed bytes, outside this verifier's scope.
            require(DIGEST.fullmatch(diff_id) and (layer["mediaType"] != TAR or diff_id == layer["digest"]),
                    "invalid-diff-id")
            verify_blob(layer)
    evidence = dict(Manifest=manifest, Config=config, Layers=layers, IndexDigest=index_digest,
                    OS=cfg["os"], Architecture=cfg["architecture"])
    return cfg.get("config", {}).get("Env", []), evidence


def bind(image, env, approved):
    require(isinstance(env, list), "invalid-env")
    values = {}
    for item in env:
        key, separator, value = item.partition("=")
        require(key and separator, "invalid-env")
        if key in BINDINGS:
            field = BINDINGS[key]
            require(field not in values, "duplicate-binding")
            values[field] = value
    artifact = dict(values, Image=image) if approved is None else approved
    require(set(artifact) == set(BINDINGS.values()) | {"Image"}, "missing-binding")
    require(artifact["Image"] == image and all(artifact[k] == v for k, v in values.items()), "binding-mismatch")
    require(artifact["Engine"] in ("vllm", "sglang", "trt-llm", "dynamo", "llm-d", "custom")
            and re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", artifact["Model"])
            and re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9_.-]{0,61}[A-Za-z0-9])?", artifact["Version"])
            and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.+-]{0,63}", artifact["RuntimeVersion"])
            and all(DIGEST.fullmatch(artifact[k]) for k in ("WeightsDigest", "TokenizerDigest")), "invalid-artifact")
    return artifact, "image-config" if len(values) == len(BINDINGS) else "external-artifact"


def verify(layout, models, image, expected=None):
    require(len(image) <= 512 and IMAGE.fullmatch(image), "invalid-image-pin")
    approved = None
    if expected is not None:
        approved, expected_digest, _ = read_file(None, expected, metadata=True)
    with directory(layout) as root:
        env, evidence = image_config(root, image.split("@")[1])
    artifact, evidence["Binding"] = bind(image, env, approved)
    if approved is not None:
        evidence["ExpectedDigest"] = expected_digest
    with directory(models) as root:
        for key in ("Weights", "Tokenizer"):
            _, _, evidence[key+"Bytes"] = read_file(root, key.lower(), expected=artifact[key+"Digest"])
    return dict(Status="VERIFIED", Artifact=artifact, Evidence=evidence)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--layout", type=Path, required=True)
    parser.add_argument("--models", type=Path, required=True)
    parser.add_argument("--image", required=True, help="independently pinned repository@sha256:manifest")
    parser.add_argument("--expected", type=Path, help="independently approved Artifact JSON")
    args = parser.parse_args()
    try:
        result = verify(args.layout, args.models, args.image, args.expected)
    except Invalid as exc:
        result = dict(Status="UNKNOWN", Reason=str(exc))
    except (KeyError, TypeError, ValueError, AttributeError, OSError, RecursionError, OverflowError):
        result = dict(Status="UNKNOWN", Reason="invalid-or-missing-input")
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0 if result["Status"] == "VERIFIED" else 2


if __name__ == "__main__":
    sys.exit(main())
