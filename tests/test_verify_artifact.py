import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


def digest(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def encoded(value):
    return json.dumps(value, separators=(",", ":")).encode()


OCI = "application/vnd.oci.image."


class VerifyArtifact(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.models = self.root / "models"
        self.models.mkdir()
        self.layout = self.root / "layout"
        self.blobs = self.layout / "blobs" / "sha256"
        self.blobs.mkdir(parents=True)
        (self.models / "weights").write_bytes(b"w" * 1048581)
        (self.models / "tokenizer").write_bytes(b"tokenizer")
        (self.layout / "oci-layout").write_text('{"imageLayoutVersion":"1.0.0"}')
        self.layer = self.blob("layer.v1.tar", b"plain tar bytes")
        self.gzip = self.blob("layer.v1.tar+gzip", b"opaque compressed bytes")
        self.artifact = dict(Model="chat", Version="v1.2", Engine="sglang", RuntimeVersion="1.0+cuda",
                             WeightsDigest=digest(b"w"*1048581), TokenizerDigest=digest(b"tokenizer"))
        self.env = ["INFERSHIFT_MODEL=chat", "INFERSHIFT_MODEL_VERSION=v1.2", "INFERSHIFT_ENGINE=sglang",
                    "INFERSHIFT_RUNTIME_VERSION=1.0+cuda", "ACCESS_TOKEN=private",
                    "INFERSHIFT_WEIGHTS_DIGEST="+self.artifact["WeightsDigest"],
                    "INFERSHIFT_TOKENIZER_DIGEST="+self.artifact["TokenizerDigest"]]
        self.config = dict(architecture="arm64", os="linux", config=dict(Env=self.env),
                           rootfs=dict(type="layers", diff_ids=[self.layer["digest"], digest(b"unpacked")]))
        self.freeze()

    def blob(self, kind, raw):
        name = digest(raw)
        (self.blobs / name[7:]).write_bytes(raw)
        return dict(digest=name, size=len(raw), mediaType=OCI+kind)

    def freeze(self, *, raw_config=None, layers=None):
        config = self.blob("config.v1+json", encoded(self.config) if raw_config is None else raw_config)
        manifest = dict(schemaVersion=2, mediaType=OCI+"manifest.v1+json", config=config,
                        layers=layers if layers is not None else [self.layer, self.gzip])
        self.manifest = self.blob("manifest.v1+json", encoded(manifest))
        self.artifact["Image"] = "registry.local:5000/team/chat@" + self.manifest["digest"]
        self.index([self.manifest])
        self.config_blob = config

    def index(self, descriptors):
        (self.layout/"index.json").write_bytes(encoded(dict(schemaVersion=2, manifests=descriptors)))

    def run_tool(self, expected=None, image=None, *, ok=False):
        args = [sys.executable, "-B", "tools/verify_artifact.py", "--layout", self.layout,
                "--models", self.models, "--image", image or self.artifact["Image"]]
        if expected is not None:
            approved = self.root/"approved.json"
            approved.write_bytes(encoded(expected))
            args.extend(["--expected", approved])
        result = subprocess.run(args, timeout=5, capture_output=True)
        self.assertEqual(result.returncode, 0 if ok else 2, result.stderr)
        self.assertNotIn(b"private", result.stdout + result.stderr)
        self.assertTrue(result.stdout, result.stderr)
        data = json.loads(result.stdout)
        if not ok:
            self.assertEqual(data["Status"], "UNKNOWN")
            self.assertNotIn("Artifact", data)
        return data

    def test_pin_and_assets_produce_reproducible_evidence_without_unpacking_or_leaking_env(self):
        result = self.run_tool(ok=True)
        self.assertEqual(result, self.run_tool(ok=True))
        self.assertEqual(result["Artifact"], self.artifact)
        evidence = result["Evidence"]
        self.assertEqual(evidence["Manifest"], self.manifest)
        self.assertEqual(evidence["Config"], self.config_blob)
        self.assertEqual(evidence["Layers"], [self.layer, self.gzip])
        self.assertEqual(evidence["WeightsBytes"], 1048581)
        self.assertEqual(evidence["TokenizerBytes"], 9)
        self.assertEqual(evidence["Binding"], "image-config")
        self.assertEqual(result["Status"], "VERIFIED")

    def test_cannot_select_by_tag_or_substitute_an_unpinned_manifest(self):
        for image in ("registry/model:latest", "registry/model@" + digest(b"other"), "../repo@" + self.manifest["digest"]):
            self.run_tool(image=image)
        self.index([self.manifest, self.manifest])
        self.run_tool()
        self.index([dict(self.manifest, size=self.manifest["size"]+1)])
        self.run_tool()
        self.index([dict(self.manifest, mediaType=OCI+"index.v1+json")])
        self.run_tool()

    def test_each_blob_and_model_file_is_checked_including_the_last_byte(self):
        for path in [self.blobs/d["digest"][7:] for d in (self.manifest, self.config_blob, self.layer, self.gzip)] + [
                self.models/"weights", self.models/"tokenizer"]:
            with self.subTest(file=path.name):
                raw = path.read_bytes()
                path.write_bytes(raw[:-1]+b"!")
                self.run_tool()
                path.write_bytes(raw)
        (self.models/"weights").unlink()
        self.run_tool()

    def test_unbound_versions_need_separately_approved_artifact_and_must_not_conflict(self):
        self.run_tool(dict(self.artifact, Version="v9"))
        self.run_tool(dict(self.artifact, RuntimeVersion="2"))
        self.run_tool(dict(self.artifact, Image="repo/image@"+digest(b"other")))
        self.env.clear()
        self.freeze()
        self.run_tool()
        self.assertEqual(self.run_tool(self.artifact, ok=True)["Evidence"]["Binding"], "external-artifact")
        for change in (dict(Version="."), dict(Engine="unknown"), dict(RuntimeVersion="v/1"),
                       dict(TokenizerDigest=digest(b"other")), dict(Model="../etc"), dict(Extra=1)):
            self.run_tool(dict(self.artifact, **change))

    def test_reject_ambiguous_json_duplicate_env_and_inconsistent_diff_ids(self):
        self.freeze(raw_config=b'{"os":"linux",'+encoded(self.config)[1:])
        self.run_tool()
        self.env.append(self.env[0])
        self.freeze()
        self.run_tool()
        self.env.pop()
        self.config["rootfs"]["diff_ids"][0] = digest(b"different")
        self.freeze()
        self.run_tool()
        self.config["rootfs"]["diff_ids"].pop()
        self.freeze()
        self.run_tool()

    def test_reject_descriptor_escapes_inline_data_and_aliases(self):
        for override in (dict(digest="../../outside"), dict(data="private"), dict(size=True),
                         dict(urls=["https://example.invalid"]), dict(digest=self.config_blob["digest"])):
            self.freeze(layers=[dict(self.layer, **override), self.gzip])
            self.run_tool()
        self.freeze(layers=[self.layer, self.layer])
        self.run_tool()

    def test_regular_files_only_no_symlinked_directory_or_model_alias(self):
        for path in (self.models/"tokenizer", self.blobs, self.layout/"index.json"):
            original = self.root / "outside"
            path.rename(original)
            path.symlink_to(original)
            self.run_tool()
            path.unlink()
            original.rename(path)
        (self.models/"tokenizer").unlink()
        os.mkfifo(self.models/"tokenizer")
        self.run_tool()

    def test_missing_or_conflicting_platform_evidence_and_unsafe_index_entries_fail(self):
        for platform in ({"os": "linux"}, {"os": "linux", "architecture": "amd64"}):
            with self.subTest(platform=platform):
                self.index([dict(self.manifest, platform=platform)])
                self.run_tool()
        self.index([self.manifest, dict(self.manifest, digest="../outside")])
        self.run_tool()

    def test_no_cross_role_blob_reference_or_embedded_subject(self):
        config_digest = self.config_blob["digest"]
        self.freeze(layers=[self.layer, dict(self.gzip, digest=config_digest, size=self.config_blob["size"])])
        result = self.run_tool()
        self.assertEqual(result["Reason"], "repeated-reference")
        self.freeze()
        body = json.loads((self.blobs/self.manifest["digest"][7:]).read_bytes())
        body["subject"] = self.manifest
        item = self.blob("manifest.v1+json", encoded(body))
        self.index([item])
        self.run_tool(image="registry/chat@" + item["digest"])
