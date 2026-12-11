"""Strict acceptance aggregation and machine-readable report."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

from .performance import run_slo_benchmark
from .scenarios import run_capacity_stress, run_canonical_scenario
from .chaos import run_chaos_campaign


@dataclass
class AcceptanceReport:
    passed: bool
    profile: str
    checks: List[Dict[str, Any]] = field(default_factory=list)
    groups: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    summary: Dict[str, Any] = field(default_factory=dict)
    canonical: Dict[str, Any] = field(default_factory=dict)
    capacity: Dict[str, Any] = field(default_factory=dict)
    chaos: Dict[str, Any] = field(default_factory=dict)
    slo: Dict[str, Any] = field(default_factory=dict)
    generatedAtMs: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "passed": self.passed,
            "profile": self.profile,
            "generatedAtMs": self.generatedAtMs,
            "summary": self.summary,
            "groups": self.groups,
            "checks": self.checks,
            "canonical": self.canonical,
            "capacity": self.capacity,
            "chaos": self.chaos,
            "slo": self.slo,
        }

    def write_json(self, output: str) -> Path:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.to_dict(), ensure_ascii=False, indent=2),
                        encoding="utf-8")
        return path


def _check(checks: List[Dict[str, Any]], group: str, name: str, passed: bool,
           detail: str = "", **metrics: Any) -> None:
    checks.append({
        "group": group,
        "name": name,
        "passed": bool(passed),
        "detail": detail,
        "metrics": metrics,
    })


def _build_groups(checks: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    groups: Dict[str, Dict[str, Any]] = {}
    for check in checks:
        group = groups.setdefault(check["group"], {
            "name": check["group"], "passedChecks": 0, "totalChecks": 0, "passed": True})
        group["totalChecks"] += 1
        if check["passed"]:
            group["passedChecks"] += 1
        else:
            group["passed"] = False
    return groups


def run_acceptance(profile: str = "standard", output: Optional[str] = None) -> AcceptanceReport:
    started = time.perf_counter()
    if profile == "fast":
        chaos_seeds, chaos_events = 2, 45
        slo_rounds, slo_iterations, real_iterations = 2, 500, 50
    elif profile == "standard":
        chaos_seeds, chaos_events = 4, 90
        slo_rounds, slo_iterations, real_iterations = 5, 2000, 200
    else:
        raise ValueError(f"unknown acceptance profile: {profile}")

    checks: List[Dict[str, Any]] = []

    canonical = run_canonical_scenario()
    for check in canonical.checks:
        _check(checks, "canonical-incident", check.name, check.passed,
               check.detail, **check.metrics)

    capacity = run_capacity_stress()
    for check in capacity.checks:
        _check(checks, "memory-capacity", check.name, check.passed,
               check.detail, **check.metrics)

    chaos = run_chaos_campaign(seeds=chaos_seeds, events_per_seed=chaos_events)
    chaos_summary = chaos.summary
    _check(checks, "chaos-campaign", "all-chaos-seeds-pass-invariants",
           chaos.passed,
           f"{chaos_summary['totalOperations']} operations across {chaos_seeds} seeds; "
           f"{chaos_summary['violationCount']} violations",
           **chaos_summary)
    _check(checks, "chaos-campaign", "chaos-terminal-deadline-5s",
           chaos_summary["maxTerminalLatencyMs"] <= 5000,
           f"max terminal latency {chaos_summary['maxTerminalLatencyMs']}ms",
           maxTerminalLatencyMs=chaos_summary["maxTerminalLatencyMs"])
    _check(checks, "chaos-campaign", "chaos-recovery-wall-deadline-2s",
           chaos_summary["maxRecoveryWallMs"] <= 2000,
           f"max recovery wall {chaos_summary['maxRecoveryWallMs']}ms",
           maxRecoveryWallMs=chaos_summary["maxRecoveryWallMs"])
    for seed in chaos.seeds:
        _check(checks, "chaos-campaign", f"seed-{seed.seed}-clean",
               seed.passed,
               f"{seed.requestCount} requests, {seed.decisionCount} decisions, "
               f"{seed.securityEventCount} fenced security events",
               seed=seed.to_dict())

    slo = run_slo_benchmark(rounds=slo_rounds, iterations=slo_iterations,
                            real_iterations=real_iterations)
    thresholds = slo.thresholds
    _check(checks, "performance-slo", "normal-tenant-throughput-at-least-80-percent",
           slo.medianThroughputRatio >= thresholds["throughputRatioMin"],
           f"median throughput ratio {slo.medianThroughputRatio:.4f} "
           f"(gate >= {thresholds['throughputRatioMin']:.2f})",
           medianThroughputRatio=slo.medianThroughputRatio,
           ratios=slo.throughputRatios)
    _check(checks, "performance-slo", "p99-increase-at-most-15-percent",
           slo.medianP99Ratio <= thresholds["p99RatioMax"],
           f"median P99 ratio {slo.medianP99Ratio:.4f} "
           f"(gate <= {thresholds['p99RatioMax']:.2f})",
           medianP99Ratio=slo.medianP99Ratio, ratios=slo.p99Ratios)
    _check(checks, "performance-slo", "real-coordinator-hotloop--observable",
           slo.realOpsPerSecond > 0 and slo.realWallMs >= 0,
           f"real hot loop {slo.realOpsPerSecond:.1f} ops/s in {slo.realWallMs:.2f}ms "
           f"(observation only)",
           realWallMs=slo.realWallMs, realOpsPerSecond=slo.realOpsPerSecond)

    groups = _build_groups(checks)
    failed_checks = [check for check in checks if not check["passed"]]
    passed = not failed_checks and canonical.passed and capacity.passed and chaos.passed and slo.passed
    elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
    report = AcceptanceReport(
        passed=passed,
        profile=profile,
        checks=checks,
        groups=groups,
        summary={
            "totalChecks": len(checks),
            "passedChecks": len(checks) - len(failed_checks),
            "failedChecks": len(failed_checks),
            "elapsedMs": elapsed_ms,
            "canonicalPassed": canonical.passed,
            "capacityPassed": capacity.passed,
            "chaosPassed": chaos.passed,
            "sloPassed": slo.passed,
        },
        canonical=canonical.to_dict(),
        capacity=capacity.to_dict(),
        chaos=chaos.to_dict(),
        slo=slo.to_dict(),
        generatedAtMs=int(time.time() * 1000),
    )
    if output:
        report.write_json(output)
    return report
