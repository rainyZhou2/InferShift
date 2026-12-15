import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from tools import package_release


class Candidate(unittest.TestCase):
    def image(self, root, arch, names):
        def write(tar, name, data):
            item = tarfile.TarInfo(name)
            item.size = len(data)
            tar.addfile(item, io.BytesIO(data))
        out = root / "image.tar"
        raw = io.BytesIO()
        with tarfile.open(fileobj=raw, mode="w") as layer:
            for name in names:
                write(layer, name, b"worker")
        with tarfile.open(out, "w") as tar:
            write(tar, "manifest.json", json.dumps([dict(RepoTags=["test:tag"], Config="config.json",
                                                         Layers=["layer.tar"])]).encode())
            write(tar, "config.json", json.dumps(dict(os="linux", architecture=arch)).encode())
            write(tar, "layer.tar", raw.getvalue())
        return out

    def test_worker_image_role_platform_and_required_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            names = ["opt/infershift/workers/"+p for p in ("bridge.py", "reviews.py", "lifecycle.py",
                     "recovery_readback.py", "outbox.py", "drain.py", "sources.py")]
            image = self.image(root, "amd64", names)
            package_release.verify_image(image, "test:tag", "amd64", "bridge")
            for arch, role in [("arm64", "bridge"), ("amd64", "site"), ("amd64", "control")]:
                with self.assertRaises(ValueError):
                    package_release.verify_image(image, "test:tag", arch, role)
            with self.assertRaises(ValueError):
                package_release.verify_image(self.image(root, "amd64", names[1:]), "test:tag", "amd64", "bridge")
