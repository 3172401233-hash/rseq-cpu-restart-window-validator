"""Command-line interface for the rseq restart-window validator."""

from __future__ import annotations

import argparse
import json
import sys
from typing import List, Optional

from .acceptance import run_acceptance
from .performance import run_slo_benchmark
from .scenarios import run_capacity_stress, run_canonical_scenario
from .chaos import run_chaos_campaign


def _print_canonical(report) -> None:
    print("== Canonical CPU restart/migration incident ==")
    for check in report.checks:
        marker = "PASS" if check.passed else "FAIL"
        print(f"[{marker}] {check.name}: {check.detail}")
        if not check.passed and check.metrics:
            print(f"       metrics={json.dumps(check.metrics, ensure_ascii=False, default=str)[:1200]}")
    print("\n== Naive negative model ==")
    print(f"passed={report.naive['passed']} incidentCount={len(report.naive['codes'])}")
    for incident in report.naive["incidents"]:
        print(f"  - {incident['code']}: {incident['message']}")
    print(f"\ncanonical passed={report.passed}; metrics="
          f"{json.dumps(report.metrics, ensure_ascii=False, default=str)[:2000]}")


def _print_chaos(report) -> None:
    print(f"chaos passed={report.passed}; operations={report.totalOperations}")
    print(json.dumps(report.summary, ensure_ascii=False, indent=2, default=str))
    for seed in report.seeds:
        print(f"seed={seed.seed} passed={seed.passed} requests={seed.requestCount} "
              f"maxLatency={seed.maxTerminalLatencyMs}ms violations={len(seed.violations)}")
        for violation in seed.violations[:10]:
            print(f"  VIOLATION {violation['code']}: {violation['message']}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="rseq-cpu-restart-window-validator",
        description="Validate generation-fenced CPU restart, migration and recovery semantics.")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run and print the canonical incident scenario.")

    chaos_parser = sub.add_parser("chaos", help="Run deterministic chaos campaign.")
    chaos_parser.add_argument("--seeds", type=int, default=4)
    chaos_parser.add_argument("--events", type=int, default=90)
    chaos_parser.add_argument("--json", action="store_true")
    chaos_parser.add_argument("--output", default="")

    acceptance_parser = sub.add_parser("acceptance", help="Run all checks and write JSON report.")
    acceptance_parser.add_argument("--profile", choices=["fast", "standard"], default="standard")
    acceptance_parser.add_argument("--strict", action="store_true",
                                   help="Return non-zero when any check fails.")
    acceptance_parser.add_argument("--output",
                                   default="artifacts/rseq-cpu-restart-window-report.json")

    bench_parser = sub.add_parser("benchmark", help="Run paired SLO benchmark.")
    bench_parser.add_argument("--rounds", type=int, default=5)
    bench_parser.add_argument("--iterations", type=int, default=2000)
    bench_parser.add_argument("--real-iterations", type=int, default=200)
    bench_parser.add_argument("--json", action="store_true")
    bench_parser.add_argument("--output", default="")

    capacity_parser = sub.add_parser("capacity", help="Run tiny-limit memory stress.")
    capacity_parser.add_argument("--json", action="store_true")
    capacity_parser.add_argument("--output", default="")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        report = run_canonical_scenario()
        _print_canonical(report)
        return 0 if report.passed else 1

    if args.command == "chaos":
        report = run_chaos_campaign(seeds=args.seeds, events_per_seed=args.events)
        payload = report.to_dict()
        if args.output:
            from pathlib import Path
            path = Path(args.output)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str),
                            encoding="utf-8")
        if args.json:
            print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
        else:
            _print_chaos(report)
        return 0 if report.passed else 1

    if args.command == "acceptance":
        report = run_acceptance(profile=args.profile, output=args.output or None)
        print(f"Acceptance {report.summary['passedChecks']}/{report.summary['totalChecks']} "
              f"checks passed in {report.summary['elapsedMs']}ms")
        for group_name, group in report.groups.items():
            marker = "PASS" if group["passed"] else "FAIL"
            print(f"[{marker}] {group_name}: {group['passedChecks']}/{group['totalChecks']}")
        if not report.passed:
            print("Failed checks:")
            for check in report.checks:
                if not check["passed"]:
                    print(f"  - [{check['group']}] {check['name']}: {check['detail']}")
        if args.output:
            print(f"Report written to {args.output}")
        if args.strict and not report.passed:
            return 1
        return 0 if report.passed else 1

    if args.command == "benchmark":
        result = run_slo_benchmark(rounds=args.rounds, iterations=args.iterations,
                                    real_iterations=args.real_iterations)
        payload = result.to_dict()
        if args.output:
            from pathlib import Path
            path = Path(args.output)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        if args.json:
            print(json.dumps(payload, ensure_ascii=False, indent=2))
        else:
            print(f"passed={result.passed}")
            print(f"median throughput ratio={result.medianThroughputRatio:.4f} "
                  f"(gate >= {result.thresholds['throughputRatioMin']})")
            print(f"median P99 ratio={result.medianP99Ratio:.4f} "
                  f"(gate <= {result.thresholds['p99RatioMax']})")
            print(f"real hot loop={result.realOpsPerSecond:.1f} ops/s "
                  f"in {result.realWallMs:.2f}ms")
        return 0 if result.passed else 1

    if args.command == "capacity":
        report = run_capacity_stress()
        payload = report.to_dict()
        if args.output:
            from pathlib import Path
            path = Path(args.output)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        if args.json:
            print(json.dumps(payload, ensure_ascii=False, indent=2))
        else:
            for check in report.checks:
                print(f"[{'PASS' if check.passed else 'FAIL'}] {check.name}: {check.detail}")
        return 0 if report.passed else 1

    parser.error(f"unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
