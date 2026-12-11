import unittest
from concurrent.futures import ThreadPoolExecutor

from rseq_cpu_restart_window_validator.coordinator import RuntimeCoordinator
from rseq_cpu_restart_window_validator.limits import ResourceLimits
from rseq_cpu_restart_window_validator.oracle import check_invariants


class ThreadedRuntimeTests(unittest.TestCase):
    def test_concurrent_admission_then_deterministic_settle(self):
        limits = ResourceLimits(
            requests_max_items=4096, requests_max_bytes=8_388_608,
            attempts_max_items=8192, attempts_max_bytes=8_388_608,
            audit_max_items=20_000, audit_max_bytes=20_000_000)
        coord = RuntimeCoordinator(limits)
        for tenant_index in range(4):
            coord.register_tenant(f"tenant-{tenant_index}", at_ms=0)
        for cpu_index in range(4):
            coord.add_cpu(
                f"cpu-{cpu_index}", at_ms=0,
                slot_ids=[f"cpu-{cpu_index}-slot-{index}" for index in range(32)],
                worker_id=f"worker-{cpu_index}")

        def admit_worker(tenant_index):
            for index in range(40):
                coord.admit(
                    f"thread-{tenant_index}-{index:03d}",
                    f"tenant-{tenant_index}", "concurrent-job", at_ms=index)

        with ThreadPoolExecutor(max_workers=8) as executor:
            list(executor.map(admit_worker, range(4)))

        summary = coord.settle(at_ms=1000, max_iterations=300)
        self.assertEqual(summary["totalRequests"], 160)
        self.assertEqual(summary["terminalRequests"], 160)
        violations = check_invariants(coord, require_terminal=True)
        self.assertEqual(violations, [])


if __name__ == "__main__":
    unittest.main()
