import unittest

from rseq_cpu_restart_window_validator.coordinator import RuntimeCoordinator
from rseq_cpu_restart_window_validator.limits import ResourceLimits
from rseq_cpu_restart_window_validator.models import CancellationRequest
from rseq_cpu_restart_window_validator.oracle import check_invariants


class IdentityFencingTests(unittest.TestCase):
    def setUp(self):
        self.coord = RuntimeCoordinator(ResourceLimits())
        self.coord.register_tenant("tenant-a", at_ms=0)
        self.coord.register_tenant("tenant-b", at_ms=0)
        self.coord.add_cpu("cpu-1", at_ms=0, slot_ids=["slot-1"], worker_id="worker-1")

    def _admit_and_dispatch(self, request_id, tenant_id, task_name, at_ms):
        self.coord.admit(request_id, tenant_id, task_name, at_ms=at_ms)
        self.coord.schedule_admissions(at_ms=at_ms)
        self.coord.dispatch_cpu("cpu-1", at_ms=at_ms + 1)
        return self.coord.requests[request_id]

    def test_late_completion_cannot_release_reused_slot(self):
        old = self._admit_and_dispatch("req-old", "tenant-a", "report-job", 10)
        old_attempt = old.current_attempt_id
        self.coord.execute_attempt(old_attempt, 20, outcome="COMMITTED")
        first_completion = self.coord.create_completion(old_attempt, "SUCCEEDED", 30)
        first_decision = self.coord.deliver_completion(first_completion, 30)
        self.assertEqual(first_decision.code, "COMPLETION_ACCEPTED")
        self.assertEqual(self.coord.slots["slot-1"].state, "FREE")

        new = self._admit_and_dispatch("req-new", "tenant-b", "report-job", 110)
        self.assertEqual(self.coord.slots["slot-1"].generation, 2)
        self.assertEqual(self.coord.slots["slot-1"].lease.request_id, "req-new")

        late = self.coord.create_completion(
            old_attempt, "SUCCEEDED", 120, completion_id="late-old-completion")
        decision = self.coord.deliver_completion(late, 120)
        self.assertEqual(decision.code, "LATE_COMPLETION_STALE_SLOT_FENCE_IGNORED")
        self.assertEqual(decision.details["currentSlotRequestId"], "req-new")
        self.assertEqual(decision.details["eventSlotGeneration"], 1)
        self.assertEqual(self.coord.slots["slot-1"].lease.request_id, "req-new")
        self.assertFalse(any(
            release.get("completionId") == "late-old-completion"
            and release.get("code") == "SLOT_RELEASED_CURRENT_LEASE"
            for release in self.coord.slot_release_log))

        self.coord.execute_attempt(new.current_attempt_id, 130, outcome="COMMITTED")
        completion = self.coord.create_completion(new.current_attempt_id, "SUCCEEDED", 140)
        complete = self.coord.deliver_completion(completion, 140)
        self.assertEqual(complete.code, "COMPLETION_ACCEPTED")

        violations = check_invariants(self.coord, require_terminal=True)
        self.assertEqual(violations, [])

    def test_stale_cancellation_fence_is_rejected(self):
        request = self._admit_and_dispatch("req-cancel", "tenant-a", "job", 10)
        lease = self.coord.slots["slot-1"].lease
        stale = CancellationRequest(
            cancel_id="cancel-stale", target_request_id="req-cancel",
            tenant_id="tenant-a", task_name="job", at_ms=20,
            target_attempt_id=lease.attempt_id, target_slot_id="slot-1",
            target_lease_id="lease-wrong-generation",
            target_slot_generation=lease.slot_generation + 99,
            target_cpu_epoch=lease.cpu_epoch + 99,
            target_worker_generation=lease.worker_generation + 99)
        decision = self.coord.deliver_cancellation(stale, 20)
        self.assertEqual(decision.code, "CANCELLATION_FENCE_STALE_IGNORED")
        self.assertEqual(self.coord.requests["req-cancel"].phase, "RUNNING")
        self.assertIsNotNone(self.coord.slots["slot-1"].lease)

        authoritative = CancellationRequest(
            cancel_id="cancel-current", target_request_id="req-cancel",
            tenant_id="tenant-a", task_name="job", at_ms=30)
        applied = self.coord.deliver_cancellation(authoritative, 30)
        self.assertEqual(applied.code, "REQUEST_CANCELLED")
        self.assertEqual(self.coord.requests["req-cancel"].terminal_outcome, "CANCELLED")
        self.assertIsNone(self.coord.slots["slot-1"].lease)

    def test_same_effect_key_dedups_across_migration_attempts(self):
        request = self._admit_and_dispatch("req-idem", "tenant-a", "write", 10)
        first_attempt = request.current_attempt_id
        first_exec = self.coord.execute_attempt(first_attempt, 20, outcome="COMMITTED")
        self.assertEqual(first_exec.code, "EXTERNAL_EFFECT_COMMITTED")

        migration = self.coord.migrate_request("req-idem", 30)
        self.assertTrue(migration.accepted)
        self.coord._reclaim_request_slots("req-idem", 30)
        self.coord.schedule_migration(at_ms=31)
        self.coord.dispatch_cpu("cpu-1", at_ms=32)
        second_attempt = self.coord.requests["req-idem"].current_attempt_id
        self.assertNotEqual(first_attempt, second_attempt)

        second_exec = self.coord.execute_attempt(second_attempt, 40, outcome="COMMITTED")
        self.assertEqual(second_exec.code, "EXTERNAL_EFFECT_DEDUPED")
        self.assertEqual(len(self.coord.effects), 1)
        effect = self.coord.effects[request.effect_key]
        self.assertEqual(effect.application_count, 2)
        self.assertEqual(len([e for e in self.coord.effects.values()
                              if e.request_id == "req-idem"]), 1)

        completion = self.coord.create_completion(second_attempt, "SUCCEEDED", 50)
        self.coord.deliver_completion(completion, 50)
        self.assertEqual(self.coord.requests["req-idem"].terminal_outcome, "SUCCEEDED")
        self.assertEqual(check_invariants(self.coord, require_terminal=True), [])


if __name__ == "__main__":
    unittest.main()
