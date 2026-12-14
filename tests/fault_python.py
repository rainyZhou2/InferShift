"""Run the Python part of the fault matrix and preserve exact test IDs."""
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


class Recorded(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.outcomes = {}

    def addSuccess(self, test):
        super().addSuccess(test)
        self.outcomes[test.id()] = "pass"


if __name__ == "__main__":
    suite = unittest.defaultTestLoader.loadTestsFromNames(sys.argv[2:])
    result = unittest.TextTestRunner(resultclass=Recorded).run(suite)
    for case, _ in result.skipped:
        result.outcomes[getattr(case, "test_case", case).id()] = "skip"
    for case, _ in result.errors + result.failures + result.expectedFailures:
        result.outcomes[getattr(case, "test_case", case).id()] = "fail"
    Path(sys.argv[1]).write_text(json.dumps({"python." + k: v for k, v in result.outcomes.items()}))
    sys.exit(0 if result.wasSuccessful() else 1)
