"""Deterministic randomized chaos campaigns for the restart window."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any, Dict, List

from .coordinator import RuntimeCoordinator
from .limits import ResourceLimits
from .models import CancellationRequest, RequestPhase
from .oracle import check_invariants


@dataclass
class ChaosSeedReport:
    seed: int
    operations: int
    passed: bool
    requestCount: int
    decisionCount: int
    securityEventCount: int
    terminalCounts: Dict[str, int] = field(default_factory=dict)
    maxTerminalLatencyMs: int = 0
    maxRecoveryWallMs: float = 0.0
    violations: List[Dict[str, Any]] = field(default_factory=list)
    coordinator: Any = field(default=None, repr=False, compare=False)

    def to_dict(self) -> Dict[str, Any]:
        data = dict(self.__dict__)
        data.pop("coordinator", None)
        return data


@dataclass
class ChaosCampaignReport:
    passed: bool
    seeds: List[ChaosSeedReport]
    totalOperations: int
    summary: Dict[str, Any]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "passed": self.passed,
            "totalOperations": self.totalOperations,
            "summary": self.summary,
            "seeds": [seed.to_dict() for seed in self.seeds],
        }


def _terminal_counts(coord: RuntimeCoordinator) -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for request in coord.requests.values():
        if request.terminal_outcome:
            counts[request.terminal_outcome] = counts.get(request.terminal_outcome, 0) + 1
    return counts


def run_chaos_seed(seed: int, operations: int = 90) -> ChaosSeedReport:
    rng = random.Random(seed)
    limits = ResourceLimits()
    coord = RuntimeCoordinator(limits)
    for tenant_id in ["tenant-a", "tenant-b", "bad-tenant"]:
        coord.register_tenant(tenant_id, weight=1.0, at_ms=0)
    coord.add_cpu("cpu-0", at_ms=0, slot_ids=["cpu0-slot-1", "cpu0-slot-2", "cpu0-slot-3"],
                  worker_id="worker-cpu0")
    coord.add_cpu("cpu-1", at_ms=0, slot_ids=["cpu1-slot-1", "cpu1-slot-2", "cpu1-slot-3"],
                  worker_id="worker-cpu1")

    at_ms = 0
    request_sequence = 0
    cancel_sequence = 0
    replacement_sequence = 0
    task_names = ["order", "report-job", "migration-flap", "billing-write", "retry-job"]

    for step in range(operations):
        at_ms = min(3200, at_ms + rng.randint(1, 20))
        action = rng.randrange(10)

        if action == 0:
            request_sequence += 1
            request_id = f"chaos-{seed}-req-{request_sequence:04d}"
            tenant_id = rng.choices(["tenant-a", "tenant-b", "bad-tenant"], weights=[4, 4, 2])[0]
            task_name = rng.choice(task_names)
            coord.admit(request_id, tenant_id, task_name, at_ms=at_ms)

        elif action == 1:
            coord.schedule_admissions(at_ms)
            coord.schedule_migration(at_ms)
            for cpu_id in list(coord.cpu_queues.keys()):
                coord.dispatch_cpu(cpu_id, at_ms)

        elif action == 2:
            running = [attempt for attempt in coord.attempts.values()
                       if attempt.state == "RUNNING" and attempt.external_calls == 0]
            if running:
                attempt = rng.choice(running)
                outcome = rng.choices(
                    ["COMMITTED", "FAILED", "UNKNOWN", "COMMITTED_RESPONSE_LOST"],
                    weights=[68, 14, 10, 8])[0]
                coord.execute_attempt(attempt.attempt_id, at_ms, outcome=outcome)
                if outcome == "COMMITTED":
                    completion = coord.create_completion(attempt.attempt_id, "SUCCEEDED", at_ms)
                    coord.deliver_completion(completion, at_ms)

        elif action == 3:
            candidates = [attempt for attempt in coord.attempts.values()
                          if attempt.state in {"EFFECT_COMMITTED", "SUCCEEDED",
                                                "UNKNOWN", "FENCED"}]
            if candidates:
                attempt = rng.choice(candidates)
                result = rng.choice(["SUCCEEDED", "FAILED"])
                completion = coord.create_completion(
                    attempt.attempt_id, result, at_ms, source_queue="chaos-late-result")
                coord.deliver_completion(completion, at_ms)

        elif action == 4:
            nonterminal = [request for request in coord.requests.values()
                           if not request.is_terminal]
            if nonterminal:
                request = rng.choice(nonterminal)
                coord.migrate_request(request.request_id, at_ms,
                                      reason="chaos-continuous-migration")
                if rng.random() < 0.75:
                    coord._reclaim_request_slots(request.request_id, at_ms)
                    coord.schedule_migration(at_ms + 1)
                    for cpu_id in list(coord.cpu_queues.keys()):
                        coord.dispatch_cpu(cpu_id, at_ms + 2)

        elif action == 5:
            online = [cpu for cpu in coord.cpus.values() if cpu.online]
            if online:
                cpu = rng.choice(online)
                coord.remove_cpu(cpu.cpu_id, at_ms, reason="chaos-scale-down")
                if rng.random() < 0.6:
                    coord.crash_worker(cpu_id=cpu.cpu_id, at_ms=at_ms + 1)
                replacement_sequence += 1
                replacement_id = f"cpu-rep-{seed}-{replacement_sequence}"
                coord.add_cpu(
                    replacement_id, at_ms=at_ms + 2,
                    slot_ids=[f"{replacement_id}-slot-1", f"{replacement_id}-slot-2"],
                    worker_id=f"worker-rep-{seed}-{replacement_sequence}")

        elif action == 6:
            active_workers = [worker for worker in coord.workers.values()
                              if worker.state == "ACTIVE"]
            if active_workers:
                worker = rng.choice(active_workers)
                coord.crash_worker(worker_id=worker.worker_id, at_ms=at_ms)
                new_worker = f"{worker.worker_id}-replacement-{step}"
                coord.replace_worker(worker.worker_id, new_worker, worker.cpu_id, at_ms + 1)

        elif action == 7:
            nonterminal = [request for request in coord.requests.values()
                           if not request.is_terminal]
            if nonterminal:
                request = rng.choice(nonterminal)
                cancel_sequence += 1
                cancellation = CancellationRequest(
                    cancel_id=f"chaos-cancel-{seed}-{cancel_sequence:04d}",
                    target_request_id=request.request_id,
                    tenant_id=request.tenant_id,
                    task_name=request.task_name,
                    at_ms=at_ms,
                    reason="chaos-cancellation")
                coord.enqueue_cancellation(cancellation)
                coord.process_cancellations(at_ms)

        elif action == 8:
            for _ in range(rng.randint(1, 8)):
                request_sequence += 1
                coord.submit_migration_retry(
                    f"chaos-bad-{seed}-{request_sequence:04d}", "bad-tenant",
                    "faulty-retry", at_ms=at_ms)

        else:
            uncertain = [request for request in coord.requests.values()
                         if request.phase == RequestPhase.RECOVERING.value
                         and request.resolution == "UNKNOWN_EXECUTION"]
            for request in uncertain:
                query = "FOUND" if coord.effects.get(request.effect_key) else "UNAVAILABLE"
                coord.resolve_unknown(request.request_id, at_ms, query_result=query)

    coord.schedule_admissions(4500)
    coord.schedule_migration(4500)
    for cpu_id in list(coord.cpu_queues.keys()):
        coord.dispatch_cpu(cpu_id, 4500)
    coord.settle(at_ms=4500, max_iterations=240)

    violations = check_invariants(coord, require_terminal=True)
    latencies = coord.terminal_latencies_ms()
    report = ChaosSeedReport(
        seed=seed,
        operations=operations,
        passed=not violations,
        requestCount=len(coord.requests),
        decisionCount=len(coord.decisions),
        securityEventCount=len(coord.security_events),
        terminalCounts=_terminal_counts(coord),
        maxTerminalLatencyMs=max(latencies.values(), default=0),
        maxRecoveryWallMs=max((m["wallElapsedMs"] for m in coord.recovery_metrics), default=0.0),
        violations=[violation.to_dict() for violation in violations],
    )
    report.coordinator = coord
    return report


def run_chaos_campaign(seeds: int = 4, events_per_seed: int = 90,
                       seed_base: int = 20261211) -> ChaosCampaignReport:
    seed_reports = [
        run_chaos_seed(seed_base + index, events_per_seed)
        for index in range(seeds)
    ]
    total_operations = sum(report.operations for report in seed_reports)
    passed = all(report.passed for report in seed_reports)
    summary = {
        "seeds": seeds,
        "eventsPerSeed": events_per_seed,
        "totalOperations": total_operations,
        "totalRequests": sum(report.requestCount for report in seed_reports),
        "totalDecisions": sum(report.decisionCount for report in seed_reports),
        "totalSecurityEvents": sum(report.securityEventCount for report in seed_reports),
        "maxTerminalLatencyMs": max((report.maxTerminalLatencyMs for report in seed_reports),
                                     default=0),
        "maxRecoveryWallMs": max((report.maxRecoveryWallMs for report in seed_reports),
                                 default=0.0),
        "terminalCounts": _merge_counts([report.terminalCounts for report in seed_reports]),
        "violationCount": sum(len(report.violations) for report in seed_reports),
    }
    return ChaosCampaignReport(passed=passed, seeds=seed_reports,
                               totalOperations=total_operations, summary=summary)


def _merge_counts(counts_list: List[Dict[str, int]]) -> Dict[str, int]:
    merged: Dict[str, int] = {}
    for counts in counts_list:
        for key, value in counts.items():
            merged[key] = merged.get(key, 0) + value
    return merged
