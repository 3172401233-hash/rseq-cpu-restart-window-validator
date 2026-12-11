import json
import tempfile
import unittest
from pathlib import Path

from rseq_cpu_restart_window_validator.chaos import run_chaos_seed
from rseq_cpu_restart_window_validator.cli import main
from rseq_cpu_restart_window_validator.performance import run_slo_benchmark


class ChaosSLOTests(unittest.TestCase):
    def test_chaos_seed_is_deterministic_and_clean(self):
        first = run_chaos_seed(424242, operations=35)
        second = run_chaos_seed(424242, operations=35)
        self.assertTrue(first.passed, first.violations)
        self.assertEqual(first.terminalCounts, second.terminalCounts)
        self.assertEqual(first.requestCount, second.requestCount)
        self.assertEqual(first.maxTerminalLatencyMs, second.maxTerminalLatencyMs)

    def test_slo_benchmark_meets_required_gates(self):
        result = run_slo_benchmark(rounds=3, iterations=500, real_iterations=20)
        self.assertTrue(result.passed, result.to_dict())
        self.assertGreaterEqual(result.medianThroughputRatio, 0.80)
        self.assertLessEqual(result.medianP99Ratio, 1.15)

    def test_cli_fast_acceptance_writes_passing_report(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output = Path(temp_dir) / "report.json"
            exit_code = main([
                "acceptance", "--profile", "fast", "--strict",
                "--output", str(output),
            ])
            self.assertEqual(exit_code, 0)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(report["passed"])
            self.assertEqual(report["summary"]["failedChecks"], 0)
            self.assertGreaterEqual(report["summary"]["passedChecks"], 30)


if __name__ == "__main__":
    unittest.main()
