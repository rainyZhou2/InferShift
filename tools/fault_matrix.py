"""Run the CPU and loopback etcd fault matrix. Never produces field approval."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

CASES = {
    "F01": ("planner.TestFailureCases/source", "planner.TestFailureCases/fallback", "control.TestShadowRequiresStream"),
    "F02": ("planner.TestFailureCases/rank", "compute.TestMemoryAndTopology", "control.TestObservedTopology",
            "compute/agent.TestGroupChecksWorkersBeforePublishingOneLogicalReplica"),
    "F03": ("planner.TestFailureCases/power", "planner.TestFailureCases/cache", "control.TestObservedTopology"),
    "F04": ("planner.TestPriorityAndConservation", "planner.TestJointAllocationProtectsConstrainedClass",
            "control.TestCrossScopeBudgetConflict", "planner.TestConditionalRecovery",
            "planner.TestAtomicSharedLinkPriorReservation"),
    "F05": ("simulation.TestHandoffHoldsBothReplicasAndAccountsOnlyTransmittedBytes",
            "routing.TestPDTransferAndRelease", "routing.TestRevokedBetweenPrefillAndDecode"),
    "F06": ("planner.TestConditionalRecovery", "planner.TestRecoveryStagesRespectHoldAndInputExpiry",
            "control.TestMonitorAndSharedLimits", "python.test_workers.Telemetry.test_reordered_dedup",
            "routing.TestConcurrentClaimsAcrossReplicas"),
    "F07": ("planner.TestFailureCases/clock", "control.TestReviewDuplicateWindowDigest",
            "python.test_workers.Telemetry.test_missing_and_conflict", "python.test_bridge.Bridge.test_outbox_restart",
            "insights.TestMeterReceiptOutlivesRecentIntervals",
            "control.TestReviewStaleSnapshotAtOtherPartition"),
    "F08": ("store.TestQuorum", "control.TestGuardedQuorum/3-members", "control.TestGuardedQuorum/5-members",
            "insights.TestRecoverFromInterruptedWorkerUsesFrozenSnapshot"),
    "F09": ("control.TestGuardedQuorum/5-members", "control.TestSignerOfflineNeverFallsBack",
            "store.TestQuorum", "control.TestIndependentSigner", "control.TestGrantTrustAndFreeze",
            "routing.TestNoForwardingWithoutAvailableGrant",
            "control.TestRenewalDeadlineCannotReopenExpiredGroup"),
    "F10": ("control.TestLostAckAndExpiry/lost", "control.TestRecoveredStopHigherTrust",
            "workflow.TestAlarmHoldIsSingleUseAndBound", "control.TestGrantTrustAndFreeze",
            "python.test_bridge.Bridge.test_drain_only_terminal_releases",
            "control.TestAtomicIsolatedRegions"),
    "F11": ("control.TestAtomicAllOrNone", "control.TestAtomicRenewNeedsReadback",
            "control.TestManagedPlan", "control.TestLostAckAndExpiry/drift", "routing.TestDryRunRequiresEveryRoute",
            "python.integration.Integration.test_guarded",
            "control.TestServingRequiresCurrentReceiptsAndPermit", "application.TestAtomicManagedDelivery"),
    "F12": ("recovery.TestRestoreRejectsUnreviewedRootsAndExpansion",
            "python.test_recovery.RecoveryTests.test_ahead_conflict_and_trust",
            "python.test_recovery.RecoveryTests.test_missing_and_repeated_imports",
            "python.test_recovery.RecoveryTests.test_independent_signature_binds_report_and_scope",
            "recovery.TestRecoveryHTTPRejectsNonProtectiveChanges", "control.TestRecoveredStopHigherTrust"),
    "F13": ("planner.TestFailureCases/adapter", "compute/agent.TestRuntimeContractVerifiedBeforeWarmup",
            "compute.TestRevalidatePinnedTargetsInTransaction", "compute.TestSiteCapabilitiesBlockUnsupportedStagesAndRuntimeDrift"),
    "F14": ("edge.TestAtomicTLSChain", "routing.TestStreamBeforeAndAfterCommit",
            "routing.TestGrantAndNoReplay", "planner.TestFailureCases/interrupted"),
    "F15": ("planner.TestDeadlineAndVersion", "control.TestGuardedAuditFailure/issuance",
            "store.TestGuardFencesEveryWrite", "control.TestInputAndModeGuards", "control.TestGuardedAuditFailure/permit"),
    "F16": ("planner.TestFailureCases/cold-start", "compute.TestInterruptedHealthResetsCanary",
            "compute.TestZeroWeightNeedsDrainAfterRouteExpiry", "compute.TestCanaryEvidenceGatesBlueGreenAndPromotion"),
    "F17": ("compute/agent.TestMetricsBindPoolInventoryAndSourceTime",
            "python.test_reference.Observation.test_missing_down_stale", "python.test_reference.Observation.test_partial_and_nan",
            "compute/agent.TestSlowDeploymentsCannotStarveHealthyReadbackOrReport"),
    "F18": ("control.TestRaceAndIsolation", "control.TestAtomicContendedReservation",
            "control.TestGrantTrustAndFreeze", "compute.TestRetireRechecksConcurrentLegacySnapshot",
            "compute/agent.TestCancellationInstallsDurableZeroReplicaFence"),
}


class Results:
    def __init__(self, required):
        self.required = required
        self.outcomes = {}

    def record(self, event):
        action = event.get("Action")
        if action not in ("pass", "fail", "skip") or "Test" not in event:
            return
        key = event["Package"].removeprefix("infershift/internal/") + "." + event["Test"]
        if self.outcomes.get(key) != "fail":
            self.outcomes[key] = action

    def report(self, returncode):
        cases = {}
        for case, names in self.required.items():
            missing = [n for n in names if n not in self.outcomes]
            # A skipped child also invalidates the evidence for its parent.
            related = {n: status for n, status in self.outcomes.items()
                       if any(n == k or n.startswith(k + "/") for k in names)}
            skipped = sorted(n for n, status in related.items() if status == "skip")
            failed = sorted(n for n, status in related.items() if status == "fail")
            cases[case] = dict(tests=names, missing=missing, skipped=skipped, failed=failed,
                               passed=bool(names) and not (missing or skipped or failed))
        state = "passed" if cases and all(c["passed"] for c in cases.values()) else "incomplete"
        if returncode or "fail" in self.outcomes.values():
            state = "failed"
        return dict(state=state, cases=cases, environment="LOCAL_CPU", writeEnabled=False,
                    physicalGPUs=0, fieldVerified=False, exitCode=returncode)


def python_cases(root, names, env, result):
    # Keep all output from nested binaries away from the JSON report on stdout.
    with tempfile.TemporaryDirectory() as folder:
        api = Path(folder) / "infershift"
        log = Path(folder) / "outcomes.json"
        build = subprocess.run(["go", "build", "-trimpath", "-mod=readonly", "-o", str(api), "./cmd/infershift"],
                               cwd=root, stdout=sys.stderr, env=dict(env, CGO_ENABLED="0"))
        if build.returncode:
            return build.returncode
        cmd = [sys.executable, "-B", "tests/fault_python.py", str(log), *names]
        tests = subprocess.run(cmd, cwd=root, stdout=sys.stderr, env=dict(env, INFERSHIFT_BIN=str(api)))
        if log.is_file():
            result.outcomes.update(json.loads(log.read_text()))
        return tests.returncode


def main():
    binary = os.environ.get("ETCD_BIN") or shutil.which("etcd")
    if not binary or not Path(binary).is_file() or not os.access(binary, os.X_OK):
        print("ETCD_BIN must point to a trusted local etcd 3.6 binary", file=sys.stderr)
        return 2
    root = Path(__file__).resolve().parents[1]
    env = dict(os.environ, ETCD_BIN=str(Path(binary).resolve()))
    targets = {tuple(name.split(".", 1)) for names in CASES.values() for name in names}
    python = sorted(name for package, name in targets if package == "python")
    targets = {(package, name) for package, name in targets if package != "python"}
    tests = sorted({name.split("/")[0] for _, name in targets})
    packages = sorted({"./internal/" + package for package, _ in targets})
    cmd = ["go", "test", "-json", "-count=1", "-timeout=4m", "-p=2",
           "-run", "^(" + "|".join(tests) + ")$", *packages]
    result = Results(CASES)
    start = time.monotonic()
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, cwd=root, env=env) as proc:
        for line in proc.stdout:
            event = json.loads(line)
            result.record(event)
            if event.get("Action") in ("fail", "skip"):
                print(event["Action"], event.get("Package"), event.get("Test", ""), file=sys.stderr)
    py_code = python_cases(root, python, env, result)
    report = result.report(proc.returncode or py_code)
    report["elapsedSeconds"] = round(time.monotonic() - start, 3)
    print(json.dumps(report, sort_keys=True, indent=2))
    return {"passed": 0, "failed": 1, "incomplete": 2}[report["state"]]


if __name__ == "__main__":
    sys.exit(main())
