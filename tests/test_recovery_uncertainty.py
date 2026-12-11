import unittest

from rseq_cpu_restart_window_validator.coordinator import RuntimeCoordinator
from rseq_cpu_restart_window_validator.limits import ResourceLimits
from rseq_cpu_restart_window_validator.oracle import check_invariants
from rseq_cpu_restart_window_validator.chaos import run_chaos_campaign


class RecoveryUncertaintyTests(unittest.TestCase):
    def setUp(self):
        self.coord = RuntimeCoordinator(ResourceLimits())
        self.coord.register_tenant("tenant-a", at_ms=0)
        self.coord.add_cpu("cpu-1", at_ms=0, slot_ids=["slot-1"], worker_id="worker-1")

    def _dispatch(self, request_id, at_ms=10):
        self.coord.admit(request_id, "tenant-a", "job", at_ms=at_ms)
        self.coord.schedule_admissions(at_ms=at_ms)
        self.coord.dispatch_cpu("cpu-1", at_ms=at_ms + 1)
        return self.coord.requests[request_id]

    def test_unresolvable_outcome_is_explicit_in_doubt(self):
        request = self._dispatch("req-unknown")
        marked = self.coord.execute_attempt(request.current_attempt_id, 20, outcome="UNKNOWN")
        self.assertEqual(marked.code, "EXECUTION_OUTCOME_MARKED_IN_DOUBT")
        self.assertEqual(self.coord.requests["req-unknown"].phase, "RECOVERING")

        resolved = self.coord.resolve_unknown("req-unknown", 100, query_result="UNAVAILABLE")
        self.assertEqual(resolved.code, "IN_DOUBT_UNRESOLVED_EXPLICIT")
        final = self.coord.requests["req-unknown"]
        self.assertEqual(final.terminal_outcome, "IN_DOUBT")
        self.assertEqual(final.terminal_code, "IN_DOUBT_UNRESOLVED_EXPLICIT")
        self.assertLessEqual(final.terminal_latency_ms(), 5000)
        self.assertEqual(check_invariants(self.coord, require_terminal=True), [])

    def test_committed_but_lost_response_reconciles_to_success(self):
        request = self._dispatch("req-resolved")
        marked = self.coord.execute_attempt(
            request.current_attempt_id, 20, outcome="COMMITTED_RESPONSE_LOST")
        self.assertEqual(marked.code, "EXECUTION_OUTCOME_MARKED_IN_DOUBT")
        self.assertTrue(self.coord.effects.get(request.effect_key))

        resolution = self.coord.resolve_unknown("req-resolved", 100, query_result="FOUND")
        self.assertIn(resolution.code, {"RECOVERY_EFFECT_LEDGER_CONFIRMED",
                                         "COMPLETION_ACCEPTED"})
        final = self.coord.requests["req-resolved"]
        self.assertEqual(final.terminal_outcome, "SUCCEEDED")
        self.assertEqual(check_invariants(self.coord, require_terminal=True), [])

    def test_chaos_campaign_meets_recovery_and_terminal_deadlines(self):
        report = run_chaos_campaign(seeds=2, events_per_seed=45)
        self.assertTrue(report.passed, [v for seed in report.seeds for v in seed.violations])
        self.assertLessEqual(report.summary["maxTerminalLatencyMs"], 5000)
        self.assertLessEqual(report.summary["maxRecoveryWallMs"], 2000)
        self.assertEqual(report.summary["violationCount"], 0)


if __name__ == "__main__":
    unittest.main()
