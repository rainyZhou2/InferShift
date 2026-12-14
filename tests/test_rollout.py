import unittest
from tools.rollout import fingerprint, inspect_workloads


class Rollout(unittest.TestCase):
    def test_approval_is_bound_to_target_revision_and_payload(self):
        data = ("kind-local", "ns", "uid", "release", 2, b"chart", b"values", b"render")
        expected = fingerprint(*data)
        for i, replacement in enumerate(["remote", "ns2", "uid2", "service", 3, b"new", b"changed", b"different"]):
            self.assertNotEqual(expected, fingerprint(*data[:i], replacement, *data[i+1:]))

    def test_preflight_fails_on_empty_or_unversioned_workloads(self):
        for value in [b"", b"kind: Secret", b"kind: ConfigMap", b"kind: Deployment\nmetadata: {}"]:
            with self.assertRaises(ValueError):
                inspect_workloads(value)
        for image in ("registry/app:latest", "registry/app", "registry.invalid/app:1"):
            with self.assertRaises(ValueError):
                inspect_workloads(self.manifest(image))
        self.assertEqual(inspect_workloads(self.manifest("registry/app:1.2.0")), ["deployment/api"])

    @staticmethod
    def manifest(image):
        return f"""kind: Deployment
metadata: {{name: api}}
spec:
  template:
    spec:
      containers:
      - image: {image}
""".encode()

