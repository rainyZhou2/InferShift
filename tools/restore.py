import argparse
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import tempfile


def verify(snapshot: Path, expected: str) -> int:
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", expected):
        raise ValueError("expected a trusted sha256 digest")
    with snapshot.open("rb") as source:
        length = os.fstat(source.fileno()).st_size - 32
        if length <= 0 or length % 512:
            raise ValueError("invalid snapshot length")
        remaining = length
        digest = hashlib.sha256()
        while remaining:
            block = source.read(min(remaining, 1024 * 1024))
            if not block:
                raise ValueError("truncated snapshot")
            digest.update(block)
            remaining -= len(block)
        if not hmac.compare_digest(digest.digest(), source.read(33)):
            raise ValueError("invalid snapshot hash")
        if not hmac.compare_digest(digest.hexdigest(), expected[7:]):
            raise ValueError("snapshot does not match trusted manifest")
        return length


def match_revision(snapshot: Path, revision: int) -> None:
    if type(revision) is not int or revision < 1:
        raise ValueError("invalid export revision")

    def unique(pairs):
        row = dict(pairs)
        if len(row) != len(pairs):
            raise ValueError("ambiguous snapshot status")
        return row

    try:
        result = subprocess.run(
            ["etcdutl", "snapshot", "status", str(snapshot.resolve()), "--write-out=json"],
            stdin=subprocess.DEVNULL, capture_output=True, check=True, timeout=300,
            env={k: v for k, v in os.environ.items() if not k.startswith("ETCD")},
        )
        status = json.loads(result.stdout, object_pairs_hook=unique)
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        raise ValueError("unable to verify snapshot revision with etcdutl") from exc
    if (not isinstance(status, dict) or type(status.get("revision")) is not int
            or status["revision"] != revision):
        raise ValueError("snapshot and export revisions differ")


def stage(snapshot: Path, expected: str, output: Path) -> None:
    if output.exists() or output.is_symlink():
        raise FileExistsError(output)
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        copy = Path(tmp) / "snapshot.db"
        shutil.copyfile(snapshot, copy)
        verify(copy, expected)
        data = Path(tmp) / "data"
        peer = "https://127.0.0.1:2380"
        subprocess.run(["etcdutl", "snapshot", "restore", str(copy),
                        "--data-dir", str(data), "--name", "isolated",
                        "--initial-cluster", "isolated=" + peer,
                        "--initial-advertise-peer-urls", peer,
                        "--initial-cluster-token", secrets.token_hex(16)],
                       check=True, timeout=1800,
                       env={k: v for k, v in os.environ.items() if not k.startswith("ETCD")})
        if not (data / "member/snap/db").is_file():
            raise RuntimeError("restored database missing")
        output.mkdir(mode=0o700)
        (data / "member").rename(output / "member")


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify or stage a detached etcd snapshot")
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("--digest", required=True)
    parser.add_argument("--stage", type=Path)
    parser.add_argument("--revision", type=int)
    args = parser.parse_args()
    if args.revision is not None:
        verify(args.snapshot, args.digest)
        match_revision(args.snapshot, args.revision)
    if args.stage:
        stage(args.snapshot, args.digest, args.stage)
        print("Staged an isolated member. No service was started.")
    else:
        print(verify(args.snapshot, args.digest), "verified bytes")


if __name__ == "__main__":
    main()
