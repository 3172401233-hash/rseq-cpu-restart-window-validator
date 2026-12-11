import unittest

from rseq_cpu_restart_window_validator.bounded import BoundedQueue, BoundedMap, FairQueue
from rseq_cpu_restart_window_validator.models import QueueEntry
from rseq_cpu_restart_window_validator.scenarios import run_capacity_stress


def entry(tenant_id, request_id=None, at_ms=0, available_at=0):
    return QueueEntry(
        entry_id=f"entry-{tenant_id}-{request_id or 'x'}",
        request_id=request_id or f"req-{tenant_id}-{at_ms}",
        tenant_id=tenant_id, task_name="job", enqueued_at_ms=at_ms,
        available_at_ms=available_at)


class FairnessAndBoundsTests(unittest.TestCase):
    def test_fair_queue_interleaves_equal_weight_tenants(self):
        queue = FairQueue("test-fair", max_items=100, max_bytes=1_000_000,
                          per_tenant_items=10)
        for tenant in ["tenant-a", "tenant-b", "tenant-c"]:
            for index in range(3):
                accepted, reason = queue.add(entry(tenant, f"{tenant}-{index}"))
                self.assertTrue(accepted, reason)
        order = [queue.pop(0).tenant_id for _ in range(9)]
        self.assertEqual(order, [
            "tenant-a", "tenant-b", "tenant-c",
            "tenant-a", "tenant-b", "tenant-c",
            "tenant-a", "tenant-b", "tenant-c",
        ])

    def test_fair_queue_enforces_tenant_quota_and_backoff(self):
        queue = FairQueue("test-fair-cap", max_items=100, max_bytes=1_000_000,
                          per_tenant_items=2)
        self.assertTrue(queue.add(entry("bad", "bad-1"))[0])
        self.assertTrue(queue.add(entry("bad", "bad-2"))[0])
        accepted, reason = queue.add(entry("bad", "bad-3"))
        self.assertFalse(accepted)
        self.assertEqual(reason, "TENANT_QUOTA_EXCEEDED")

        self.assertEqual(queue.pop(at_ms=0).request_id, "bad-1")
        self.assertEqual(queue.pop(at_ms=0).request_id, "bad-2")

        queue.add(entry("backoff", "backoff-1", at_ms=0, available_at=1000))
        queue.add(entry("ready", "ready-1", at_ms=0))
        self.assertEqual(queue.pop(at_ms=100).request_id, "ready-1")
        self.assertIsNone(queue.pop(at_ms=100))
        self.assertEqual(queue.pop(at_ms=1000).request_id, "backoff-1")

    def test_bounded_containers_enforce_count_and_bytes(self):
        class Record:
            estimated_bytes = 100

        bounded_queue = BoundedQueue("q", max_items=2, max_bytes=250)
        self.assertTrue(bounded_queue.offer(Record()))
        self.assertTrue(bounded_queue.offer(Record()))
        self.assertFalse(bounded_queue.offer(Record()))
        self.assertEqual(len(bounded_queue), 2)
        self.assertLessEqual(bounded_queue.total_bytes, 250)

        bounded_map = BoundedMap("m", max_items=2, max_bytes=1_000_000)
        bounded_map.put("a", Record())
        bounded_map.put("b", Record())
        with self.assertRaises(Exception):
            bounded_map.put("c", Record())

    def test_capacity_stress_report_passes(self):
        report = run_capacity_stress()
        failed = [check.name for check in report.checks if not check.passed]
        self.assertEqual(failed, [], failed)
        self.assertTrue(report.passed)


if __name__ == "__main__":
    unittest.main()
