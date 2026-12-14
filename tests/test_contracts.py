"""Offline checks for release contract references and the new operation payloads."""
import json
from pathlib import Path
import unittest

from jsonschema import Draft202012Validator, ValidationError
import yaml

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"


class Contracts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.docs = {p.name: yaml.safe_load(p.read_text()) for p in CONTRACTS.glob("*.yaml")}
        cls.docs.update({p.name: json.loads(p.read_text()) for p in CONTRACTS.glob("*.json")})

    def test_refs_and_schemas(self):
        version = json.loads((ROOT / "web/package.json").read_text())["version"]

        def visit(source, node):
            if isinstance(node, dict):
                if "$ref" in node:
                    file, _, path = node["$ref"].partition("#")
                    target = self.docs[file.removeprefix("./") or source]
                    for segment in path.split("/")[1:]:
                        target = target[segment.replace("~1", "/").replace("~0", "~")]
                    self.assertIsNotNone(target)
                if "schema" in node and isinstance(node["schema"], dict):
                    Draft202012Validator.check_schema(node["schema"])
                for value in node.values():
                    visit(source, value)
            elif isinstance(node, list):
                for value in node:
                    visit(source, value)

        for name, doc in self.docs.items():
            with self.subTest(document=name):
                if name.endswith(".yaml"):
                    self.assertEqual(doc["info"]["version"], version)
                    for schema in doc["components"].get("schemas", {}).values():
                        Draft202012Validator.check_schema(schema)
                else:
                    Draft202012Validator.check_schema(doc)
                visit(name, doc)

    def test_new_commands_reject_ambiguous_or_unbounded_requests(self):
        doc = self.docs["operations.yaml"]

        def validator(path):
            schema = doc["paths"][path]["post"]["requestBody"]["content"]["application/json"]["schema"]
            return Draft202012Validator(dict(schema, components=doc["components"]))

        quota = dict(GPUs=1, RPS=1, InFlight=1)
        unit = dict(ID="root", Name="team", Parent="", Owner="", Quota=quota)
        change = dict(RequestID="unit", Version=0, Unit=unit)
        org = validator("/v1/organization")
        org.validate(change)
        quota["GPUs"] = 0
        with self.assertRaises(ValidationError):
            org.validate(change)
        series = validator("/v1/insights/drills")
        body = dict(RequestID="test", Snapshot="sha256:"+"a"*64, Class="chat", Domains=["power"],
                    RPS=20, ThresholdBPS=9990)
        series.validate(body)
        for invalid in [dict(Domains=["power", "power"]), dict(RPS=667), dict(Guarded=True)]:
            with self.assertRaises(ValidationError):
                series.validate(dict(body, **invalid))
