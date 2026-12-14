import subprocess
import unittest
from pathlib import Path
from unittest import mock

from tools import restore


class SnapshotRevision(unittest.TestCase):
    @mock.patch("tools.restore.subprocess.run")
    def test_status_revision_binds_the_export(self, run):
        run.return_value.stdout = b'{"hash":2,"revision":42,"totalKey":8}'
        with mock.patch.dict("os.environ", {"ETCDCTL_ENDPOINTS": "https://invalid"}):
            restore.match_revision(Path("snapshot.db"), 42)
        args, options = run.call_args
        self.assertEqual(args[0][:3], ["etcdutl", "snapshot", "status"])
        self.assertIn("--write-out=json", args[0])
        self.assertNotIn("ETCDCTL_ENDPOINTS", options["env"])
        self.assertTrue(options["check"])
        with self.assertRaises(ValueError):
            restore.match_revision(Path("snapshot.db"), 43)

    @mock.patch("tools.restore.subprocess.run")
    def test_missing_ambiguous_or_malformed_status_is_never_verified(self, run):
        for blob in (b'{}', b'{"revision":42,"revision":42}', b'{"revision":"42"}',
                     b'{"revision":42.0}', b'{"revision":true}', b'null', b'bad'):
            with self.subTest(blob=blob), self.assertRaises(ValueError):
                run.return_value.stdout = blob
                restore.match_revision(Path("snapshot.db"), 42)
        for failure in (FileNotFoundError(), subprocess.TimeoutExpired("etcdutl", 60),
                        subprocess.CalledProcessError(1, "etcdutl")):
            with self.subTest(failure=failure), self.assertRaises(ValueError):
                run.side_effect = failure
                restore.match_revision(Path("snapshot.db"), 42)
