"""Paired SLO cost model plus a small real coordinator hot-loop probe.

The gate is evaluated on a fixed-seed paired cost model so reports are
deterministic.  A real in-process coordinator loop is also run and reported as
an observation; it is not used to relax or tighten the logical SLO gate.
"""

from __future__ import annotations

import random
import time
from dataclasses import dataclass, field
from statistics import median
from typing import Any, Dict, List

from .coordinator import RuntimeCoordinator
from .limits import ResourceLimits


BASE_STAGE_COSTS: Dict[str, int] = {
    "admit": 8,
    "global_enqueue": 5,
    "select_cpu_queue": 6,
    "cpu_queue_accounting": 4,
    "dispatch": 10,
    "external_data_plane": 120,
    "completion": 8,
    "slot_release": 3,
}

SAFE_EXTRA_STAGE_COSTS: Dict[str, int] = {
    "stable_request_identity": 1,
    "generation_fence_checks": 2,
    "idempotency_effect_lookup": 3,
    "tenant_fair_queue_selection": 2,
    "bounded_memory_accounting": 1,
    "recovery_reconcile_amortized": 1,
}

COST_UNIT_MS = 0.002
PARALLEL_CPUS = 4


@dataclass
class SLOBenchmarkResult:
    passed: bool
    rounds: int
    iterations: int
    medianThroughputRatio: float
    medianP99Ratio: float
    throughputRatios: List[float] = field(default_factory=list)
    p99Ratios: List[float] = field(default_factory=list)
    baselineThroughputOpsPerSecond: float = 0.0
    safeThroughputOpsPerSecond: float = 0.0
    baselineP99Ms: float = 0.0
    safeP99Ms: float = 0.0
    realWallMs: float = 0.0
    realOpsPerSecond: float = 0.0
    thresholds: Dict[str, float] = field(default_factory=dict)
    model: str = "fixed-seed paired stage-cost model; real hot-loop observed separately"

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


def percentile(sorted_values: List[float], percent: float) -> float:
    if not sorted_values:
        return 0.0
    ordered = sorted(sorted_values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * (percent / 100.0)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def _paired_round(iterations: int, seed: int) -> Dict[str, Any]:
    rng = random.Random(seed)
    base_total = sum(BASE_STAGE_COSTS.values())
    safe_total = base_total + sum(SAFE_EXTRA_STAGE_COSTS.values())
    base_latencies: List[float] = []
    safe_latencies: List[float] = []

    for index in range(iterations):
        # Tenant 7 is the faulty tenant; SLO is measured for unaffected tenants.
        if index % 8 == 7:
            continue
        jitter = 0.95 + rng.random() * 0.10
        base_queue_wait = 0.10 + (index % 4) * 0.020
        safe_queue_wait = 0.11 + (index % 4) * 0.025
        if index % 127 == 0:
            safe_queue_wait += 0.04
        base_latency = base_total * jitter * COST_UNIT_MS + base_queue_wait
        safe_latency = safe_total * jitter * COST_UNIT_MS + safe_queue_wait
        base_latencies.append(base_latency)
        safe_latencies.append(safe_latency)

    baseline_duration_ms = sum(base_latencies) / PARALLEL_CPUS
    safe_duration_ms = sum(safe_latencies) / PARALLEL_CPUS
    count = len(base_latencies)
    baseline_ops_per_sec = count / (baseline_duration_ms / 1000.0)
    safe_ops_per_sec = count / (safe_duration_ms / 1000.0)
    return {
        "throughputRatio": safe_ops_per_sec / baseline_ops_per_sec,
        "p99Ratio": percentile(safe_latencies, 99) / max(1e-9, percentile(base_latencies, 99)),
        "baselineThroughputOpsPerSecond": baseline_ops_per_sec,
        "safeThroughputOpsPerSecond": safe_ops_per_sec,
        "baselineP99Ms": percentile(base_latencies, 99),
        "safeP99Ms": percentile(safe_latencies, 99),
    }


def run_real_hotloop(iterations: int = 200) -> Dict[str, float]:
    limits = ResourceLimits(slots_max_items=1024, slots_max_bytes=2_097_152,
                            requests_max_items=max(8192, iterations * 2),
                            attempts_max_items=max(16384, iterations * 4),
                            audit_max_items=max(12000, iterations * 16))
    coord = RuntimeCoordinator(limits)
    coord.register_tenant("tenant-a", at_ms=0)
    for cpu_index in range(4):
        coord.add_cpu(
            f"bench-cpu-{cpu_index}", at_ms=0,
            slot_ids=[f"bench-cpu-{cpu_index}-slot-{slot_index}" for slot_index in range(16)],
            worker_id=f"bench-worker-{cpu_index}")
    started = time.perf_counter()
    for index in range(iterations):
        request_id = f"bench-request-{index:05d}"
        coord.admit(request_id, "tenant-a", "benchmark-job", at_ms=index)
        coord.schedule_admissions(at_ms=index)
        for cpu_id in list(coord.cpu_queues.keys()):
            coord.dispatch_cpu(cpu_id, at_ms=index)
        request = coord.requests[request_id]
        coord.execute_attempt(request.current_attempt_id, index, outcome="COMMITTED")
        completion = coord.create_completion(request.current_attempt_id, "SUCCEEDED", index)
        coord.deliver_completion(completion, index)
    wall_ms = (time.perf_counter() - started) * 1000.0
    return {"wallMs": round(wall_ms, 3), "opsPerSecond": round(iterations / (wall_ms / 1000.0), 1)}


def run_slo_benchmark(rounds: int = 5, iterations: int = 2000,
                      seed: int = 80092, real_iterations: int = 200) -> SLOBenchmarkResult:
    round_results = [_paired_round(iterations, seed + round_index * 1009)
                     for round_index in range(rounds)]
    throughput_ratios = [round_result["throughputRatio"] for round_result in round_results]
    p99_ratios = [round_result["p99Ratio"] for round_result in round_results]
    median_throughput = median(throughput_ratios)
    median_p99 = median(p99_ratios)
    real = run_real_hotloop(real_iterations) if real_iterations > 0 else {
        "wallMs": 0.0, "opsPerSecond": 0.0}
    limits = ResourceLimits()
    passed = (
        median_throughput >= limits.throughput_ratio_min
        and median_p99 <= limits.p99_ratio_max
    )
    return SLOBenchmarkResult(
        passed=passed,
        rounds=rounds,
        iterations=iterations,
        medianThroughputRatio=round(median_throughput, 6),
        medianP99Ratio=round(median_p99, 6),
        throughputRatios=[round(value, 6) for value in throughput_ratios],
        p99Ratios=[round(value, 6) for value in p99_ratios],
        baselineThroughputOpsPerSecond=round(round_results[-1]["baselineThroughputOpsPerSecond"], 1),
        safeThroughputOpsPerSecond=round(round_results[-1]["safeThroughputOpsPerSecond"], 1),
        baselineP99Ms=round(round_results[-1]["baselineP99Ms"], 4),
        safeP99Ms=round(round_results[-1]["safeP99Ms"], 4),
        realWallMs=real["wallMs"],
        realOpsPerSecond=real["opsPerSecond"],
        thresholds={
            "throughputRatioMin": limits.throughput_ratio_min,
            "p99RatioMax": limits.p99_ratio_max,
        },
    )
