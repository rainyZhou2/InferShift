import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from tools.restore import stage, verify

class Restore(unittest.TestCase):
    def test_tampered_and_wrong_manifest(self):
        with tempfile.TemporaryDirectory() as root:
            f = Path(root) / "snapshot.db"
            raw = bytes(4096)
            digest = hashlib.sha256(raw).digest()
            f.write_bytes(raw + digest)
            expected = "sha256:" + digest.hex()
            self.assertEqual(verify(f, expected), 4096)
            with self.assertRaises(ValueError):
                verify(f, "sha256:" + "0"*64)
            f.write_bytes(b"1" + raw[1:] + digest)
            with self.assertRaises(ValueError):
                verify(f, expected)

    def test_stage_is_offline_and_requires_new_directory(self):
        with tempfile.TemporaryDirectory() as root, mock.patch("tools.restore.subprocess.run") as run:
            f = Path(root) / "snapshot.db"
            raw = bytes(4096)
            digest = hashlib.sha256(raw).digest()
            f.write_bytes(raw + digest)
            expected = "sha256:" + digest.hex()
            with self.assertRaises(FileExistsError):
                stage(f, expected, Path(root))
            run.assert_not_called()
            output = Path(root) / "isolated"
            def restore(args, **kwargs):
                self.assertEqual(args[:3], ["etcdutl", "snapshot", "restore"])
                self.assertNotIn("--skip-hash-check", args)
                self.assertTrue(kwargs["check"])
                target = Path(args[args.index("--data-dir")+1])
                (target/"member/snap").mkdir(parents=True)
                (target/"member/snap/db").write_bytes(raw)
            run.side_effect = restore
            stage(f, expected, output)
            self.assertTrue((output / "member/snap/db").is_file())
            self.assertEqual(run.call_count,1)
