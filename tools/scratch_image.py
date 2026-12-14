import argparse
import hashlib
import io
import json
from pathlib import Path
import re
import tarfile
import tempfile


def serialized(v):
    return json.dumps(v, separators=(",", ":"), sort_keys=True).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def entry(archive, name, data, mode=0o644):
    meta = tarfile.TarInfo(name)
    meta.mode = mode
    meta.size = len(data)
    archive.addfile(meta, io.BytesIO(data))


def build(directory, console, output, tag):
    if not re.fullmatch(r"[a-z0-9][a-z0-9./_-]*:[a-zA-Z0-9._-]+", tag):
        raise ValueError("invalid image tag")
    if not (console / "index.html").is_file():
        raise ValueError("missing console build")
    with tempfile.TemporaryFile() as layer:
        with tarfile.open(fileobj=layer, mode="w") as archive:
            for name in ("infershift", "router", "agent", "scale"):
                data = (directory / name).read_bytes()
                if data[:6] != b"\x7fELF\x02\x01" or data[18:20] != b"\xb7\0":
                    raise ValueError("expected Linux ARM64 executables")
                entry(archive, name, data, 0o755)
            for asset in sorted(console.rglob("*")):
                if asset.is_symlink():
                    raise ValueError("unexpected asset link")
                if asset.is_file():
                    entry(archive, "console/" + asset.relative_to(console).as_posix(), asset.read_bytes())
        size = layer.tell()
        layer.seek(0)
        checksum = hashlib.file_digest(layer, "sha256").hexdigest()
        config = serialized(dict(architecture="arm64", os="linux", rootfs=dict(type="layers", diff_ids=["sha256:" + checksum]),
                                 config=dict(User="65532:65532", Entrypoint=["/infershift"], ExposedPorts={"8443/tcp": {}})))
        def descriptor(kind, sha, count):
            return dict(mediaType="application/vnd.oci.image." + kind, digest="sha256:" + sha, size=count)
        manifest = serialized(dict(schemaVersion=2, mediaType="application/vnd.oci.image.manifest.v1+json",
                                   config=descriptor("config.v1+json", digest(config), len(config)),
                                   layers=[descriptor("layer.v1.tar", checksum, size)]))
        item = descriptor("manifest.v1+json", digest(manifest), len(manifest))
        item["annotations"] = {"org.opencontainers.image.ref.name": tag, "io.containerd.image.name": tag}
        base = "blobs/sha256/"
        with tarfile.open(output, "x") as archive:
            entry(archive, "oci-layout", serialized({"imageLayoutVersion": "1.0.0"}))
            entry(archive, "index.json", serialized(dict(schemaVersion=2, manifests=[item])))
            entry(archive, "manifest.json", serialized([dict(Config=base + digest(config), RepoTags=[tag],
                                                            Layers=[base + checksum])]))
            entry(archive, base + digest(config), config)
            entry(archive, base + digest(manifest), manifest)
            layer.seek(0)
            info = tarfile.TarInfo(base + checksum)
            info.size = size
            archive.addfile(info, layer)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", type=Path, required=True)
    parser.add_argument("--console", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--tag", required=True)
    opts = parser.parse_args()
    build(opts.bin, opts.console, opts.output, opts.tag)
