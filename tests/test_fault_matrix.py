import unittest

from tools import fault_matrix


class LocalValidation(unittest.TestCase):
    def test_parent_green_does_not_hide_missing_or_skipped_subtest(self):
        required = {"F01": ("planner.TestCases/source",), "F02": ("planner.TestRank",)}
        results = fault_matrix.Results(required)
        for name, status in [("TestCases", "pass"), ("TestRank", "skip")]:
            results.record({"Action": status, "Package": "infershift/internal/planner", "Test": name})
        report = results.report(0)
        self.assertEqual(report["state"], "incomplete")
        self.assertEqual(report["cases"]["F01"]["missing"], ["planner.TestCases/source"])
        self.assertEqual(report["cases"]["F02"]["skipped"], ["planner.TestRank"])
        self.assertFalse(report["writeEnabled"])

    def test_reject_failed_command_and_duplicate_failure(self):
        cases = {"F01": ("planner.TestCases/source",)}
        result = fault_matrix.Results(cases)
        def observe(status):
            result.record({"Action": status, "Package": "infershift/internal/planner",
                           "Test": "TestCases/source"})
        observe("pass")
        self.assertEqual(result.report(0)["state"], "passed")
        self.assertEqual(result.report(1)["state"], "failed")
        observe("fail")
        observe("pass")
        self.assertEqual(result.report(0)["state"], "failed")

    def test_no_etcd_does_not_silently_pass(self):
        cases = {"F09": ("control.TestGuardedQuorum/5-members",)}
        result = fault_matrix.Results(cases)
        result.record({"Action": "skip", "Package": "infershift/internal/control", "Test": "TestGuardedQuorum"})
        self.assertNotEqual(result.report(0)["state"], "passed")

    def test_matrix_has_all_cases_and_required_tests(self):
        self.assertEqual(set(fault_matrix.CASES), {f"F{k:02}" for k in range(1, 19)})
        self.assertTrue(all(fault_matrix.CASES.values()))
        self.assertEqual(fault_matrix.Results({"empty": ()}).report(0)["state"], "incomplete")

    def test_python_evidence_is_required_and_no_skip_is_accepted(self):
        names = fault_matrix.CASES["F11"]
        self.assertIn("python.integration.Integration.test_guarded", names)
        result = fault_matrix.Results({"F11": names})
        for key in names:
            result.outcomes[key] = "skip" if key.startswith("python.") else "pass"
        self.assertEqual(result.report(0)["state"], "incomplete")
        result.outcomes["python.integration.Integration.test_guarded"]="pass"
        self.assertEqual(result.report(0)["state"], "passed")
