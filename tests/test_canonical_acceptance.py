import unittest

from rseq_cpu_restart_window_validator.legacy import NaiveRuntime
from rseq_cpu_restart_window_validator.scenarios import run_canonical_scenario


class CanonicalAcceptanceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = run_canonical_scenario()

    def test_canonical_report_passes_every_check(self):
        failed = [check.name for check in self.report.checks if not check.passed]
        self.assertEqual(failed, [], failed)
        self.assertTrue(self.report.passed)
        self.assertEqual(len(self.report.checks), 16)

    def test_canonical_deadlines_and_caps(self):
        self.assertLessEqual(self.report.metrics["maxTerminalLatencyMs"], 5000)
        self.assertLessEqual(self.report.metrics["maxRecoveryWallMs"], 2000)
        self.assertLessEqual(self.report.metrics["maxRecoveryLogicalMs"], 2000)
        self.assertEqual(self.report.metrics["violationCount"], 0)
        self.assertEqual(self.report.metrics["floodQuotaRejects"], 76)

    def test_naive_model_reproduces_all_task_incidents(self):
        naive = NaiveRuntime().run_canonical()
        self.assertTrue(naive["passed"], naive["codes"])
        for code in naive["expectedCodes"]:
            self.assertIn(code, naive["codes"])
        self.assertEqual(naive["externalEffectCount"], 2)
        self.assertEqual(naive["duplicateRequestEffects"].get("req-effect-old"), 2)
        late_release = next(
            event for event in naive["slotReleaseEvents"]
            if event["lateRequestId"] == "req-effect-old")
        self.assertEqual(late_release["releasedCurrentRequestId"], "req-name-new")
        self.assertTrue(any(
            record["cancelledRequestId"] == "req-name-new"
            and record["cancelledTenantId"] == "tenant-b"
            for record in naive["cancelledByName"]))
        self.assertIsNone(naive["flapTerminal"])
        self.assertFalse(naive["unaffectedScheduledDuringPump"])
        self.assertGreater(naive["migrationQueueLength"], 0)


if __name__ == "__main__":
    unittest.main()
