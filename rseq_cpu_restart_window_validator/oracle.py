"""Independent invariant checks for a coordinator run."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

from .coordinator import RuntimeCoordinator
from .models import TERMINAL_PHASES, RequestPhase, SlotState, Violation
from .errors import Code


def _violation(code: str, message: str, subject_id: str = "", **details: Any) -> Violation:
    return Violation(code=code, message=message, subject_id=subject_id, details=details)


def _check_container(name: str, stats: Dict[str, Any]) -> List[Violation]:
    violations: List[Violation] = []
    if stats.get("items", 0) > stats.get("maxItems", 0):
        violations.append(_violation(
            "MEMORY_ITEM_LIMIT_EXCEEDED", f"{name} item cap exceeded", name, stats=stats))
    if stats.get("bytes", 0) > stats.get("maxBytes", 0):
        violations.append(_violation(
            "MEMORY_BYTE_LIMIT_EXCEEDED", f"{name} byte cap exceeded", name, stats=stats))
    return violations


def check_memory_bounds(coord: RuntimeCoordinator) -> List[Violation]:
    violations: List[Violation] = []
    memory = coord.memory_stats()
    for name, stats in memory.items():
        if name == "cpuQueues":
            for cpu_id, cpu_stats in stats.items():
                violations.extend(_check_container(f"cpu-queue:{cpu_id}", cpu_stats))
        elif isinstance(stats, dict) and "maxItems" in stats:
            violations.extend(_check_container(name, stats))
    for queue in coord.cpu_queues.values():
        violations.extend(_check_container(queue.name, queue.stats()))
    return violations


def check_request_lifecycle(coord: RuntimeCoordinator,
                            require_terminal: bool = False) -> List[Violation]:
    violations: List[Violation] = []
    for request_id, request in coord.requests.items():
        if request.tenant_id not in coord.tenants:
            violations.append(_violation(
                "REQUEST_TENANT_MISSING", "request references unknown tenant", request_id))
        if request.phase not in {phase.value for phase in RequestPhase}:
            violations.append(_violation(
                "UNKNOWN_REQUEST_PHASE", "request has unknown phase", request_id,
                phase=request.phase))
        if request.is_terminal:
            if request.terminal_outcome not in {phase.value for phase in TERMINAL_PHASES}:
                violations.append(_violation(
                    "TERMINAL_WITHOUT_EXPLAINABLE_OUTCOME",
                    "terminal request lacks valid outcome", request_id))
            if request.terminal_at_ms is None or request.terminal_code is None:
                violations.append(_violation(
                    "TERMINAL_RECORD_INCOMPLETE",
                    "terminal request lacks time/code", request_id))
            latency = request.terminal_latency_ms()
            if latency is not None and latency > coord.limits.terminal_deadline_ms:
                violations.append(_violation(
                    "TERMINAL_DEADLINE_EXCEEDED",
                    f"request terminal latency {latency}ms exceeds "
                    f"{coord.limits.terminal_deadline_ms}ms", request_id,
                    latencyMs=latency, deadlineMs=coord.limits.terminal_deadline_ms))
        elif require_terminal:
            violations.append(_violation(
                "REQUEST_NOT_TERMINAL", "campaign ended with non-terminal request",
                request_id, phase=request.phase, resolution=request.resolution))

        if request.external_effect_committed:
            effect = coord.effects.get(request.effect_key)
            if effect is None:
                violations.append(_violation(
                    "CONFIRMED_EFFECT_LEDGER_MISSING",
                    "committed external effect is absent from durable effect ledger",
                    request_id, effectKey=request.effect_key))
            elif effect.request_id != request.request_id or effect.tenant_id != request.tenant_id:
                violations.append(_violation(
                    "EFFECT_OWNERSHIP_MISMATCH",
                    "effect ledger ownership differs from request", request_id,
                    effect=effect.to_dict()))
            if request.is_terminal and request.terminal_outcome != RequestPhase.SUCCEEDED.value:
                violations.append(_violation(
                    "CONFIRMED_EFFECT_NOT_RESOLVED_SUCCESS",
                    "committed effect cannot end as failure/cancel/unknown",
                    request_id, terminal=request.terminal_outcome))
    return violations


def check_effect_idempotency(coord: RuntimeCoordinator) -> List[Violation]:
    violations: List[Violation] = []
    seen_identity: Dict[Tuple[str, str], str] = {}
    for effect_key, effect in coord.effects.items():
        if effect.effect_key != effect_key:
            violations.append(_violation("EFFECT_KEY_MAP_MISMATCH",
                                         "effect map key differs from record key", effect_key))
        identity = (effect.request_id, effect.operation)
        if identity in seen_identity and seen_identity[identity] != effect_key:
            violations.append(_violation(
                "MULTIPLE_EFFECTS_FOR_REQUEST_OPERATION",
                "same stable request operation has two effect keys",
                effect.request_id, keys=[seen_identity[identity], effect_key]))
        seen_identity[identity] = effect_key
        request = coord.requests.get(effect.request_id)
        if request is not None and request.tenant_id != effect.tenant_id:
            violations.append(_violation("EFFECT_TENANT_CROSSING",
                                         "effect belongs to different tenant", effect_key))
    violations.extend(coord.violations)
    return violations


def check_slot_generations(coord: RuntimeCoordinator) -> List[Violation]:
    violations: List[Violation] = []
    for slot_id, slot in coord.slots.items():
        if slot.slot_id != slot_id:
            violations.append(_violation("SLOT_MAP_KEY_MISMATCH",
                                         "slot map key differs", slot_id))
        lease = slot.lease
        if lease is None:
            continue
        if slot.state not in {state.value for state in SlotState}:
            violations.append(_violation("SLOT_STATE_INVALID", "invalid slot state", slot_id,
                                         state=slot.state))
        if slot.generation != lease.slot_generation:
            violations.append(_violation(
                "SLOT_GENERATION_DESYNC",
                "slot generation and lease generation differ", slot_id,
                slotGeneration=slot.generation, leaseGeneration=lease.slot_generation))
        request = coord.requests.get(lease.request_id)
        if request is None:
            violations.append(_violation("SLOT_LEASE_WITHOUT_REQUEST",
                                          "slot lease references missing request", slot_id))
        elif request.tenant_id != lease.tenant_id:
            violations.append(_violation("SLOT_TENANT_CROSSING",
                                         "slot lease crosses tenant boundary", slot_id))
        attempt = coord.attempts.get(lease.attempt_id)
        if attempt is None:
            violations.append(_violation("SLOT_LEASE_WITHOUT_ATTEMPT",
                                          "slot lease references missing attempt", slot_id))
        else:
            expected = {
                "slotId": attempt.slot_id,
                "slotGeneration": attempt.slot_generation,
                "leaseId": attempt.lease_id,
                "cpuId": attempt.cpu_id,
                "cpuEpoch": attempt.cpu_epoch,
                "workerId": attempt.worker_id,
                "workerGeneration": attempt.worker_generation,
            }
            actual = lease.fence_tuple()
            for key, expected_value in expected.items():
                actual_key = key[0].lower() + key[1:]
                if actual.get(actual_key) != expected_value:
                    violations.append(_violation(
                        "LEASE_ATTEMPT_FENCE_MISMATCH",
                        f"{key} differs between lease and attempt", slot_id,
                        key=key, expected=expected_value, actual=actual.get(actual_key)))
    return violations


def check_queue_bindings(coord: RuntimeCoordinator) -> List[Violation]:
    violations: List[Violation] = []
    queues = [coord.admission, coord.migration]
    queues.extend(coord.cpu_queues.values())
    for queue in queues:
        for entry in queue:
            request = coord.requests.get(getattr(entry, "request_id", ""))
            if request is None:
                violations.append(_violation(
                    "QUEUE_ENTRY_WITHOUT_REQUEST", "queue entry has no request",
                    getattr(entry, "entry_id", "unknown"), queue=getattr(queue, "name", "")))
            elif request.tenant_id != getattr(entry, "tenant_id", None):
                violations.append(_violation(
                    "QUEUE_TENANT_CROSSING", "queue entry tenant differs from request",
                    request.request_id, queue=getattr(queue, "name", "")))
    for migration in coord.migrations.values():
        request = coord.requests.get(migration.request_id)
        if request is None:
            violations.append(_violation("MIGRATION_WITHOUT_REQUEST",
                                         "migration record has no request", migration.migration_id))
        elif request.tenant_id != migration.tenant_id:
            violations.append(_violation("MIGRATION_TENANT_CROSSING",
                                         "migration crosses tenant", migration.migration_id))
    for cancellation in coord.cancellations:
        request = coord.requests.get(cancellation.target_request_id)
        if request is not None and request.tenant_id != cancellation.tenant_id:
            violations.append(_violation("CANCELLATION_TENANT_CROSSING",
                                          "cancellation crosses tenant", cancellation.cancel_id))
    return violations


def check_late_result_safety(coord: RuntimeCoordinator) -> List[Violation]:
    violations: List[Violation] = []
    for release in coord.slot_release_log:
        if release.get("code") != Code.SLOT_RELEASED:
            continue
        completion_id = release.get("completionId")
        if not completion_id:
            request = coord.requests.get(release.get("requestId", ""))
            if release.get("reason") == "external_failure_terminal" and (
                request is None or request.terminal_outcome == RequestPhase.FAILED.value
            ):
                continue
            violations.append(_violation(
                "RELEASE_WITHOUT_COMPLETION",
                "current-lease release lacks a completion or approved failure path",
                release.get("slotId", ""), release=release))
            continue
        event = next((event for event in coord.completions if event.completion_id == completion_id),
                     None)
        if event is None:
            violations.append(_violation("RELEASE_WITHOUT_COMPLETION",
                                         "current-lease release lacks completion event",
                                         release.get("slotId", ""), release=release))
            continue
        if event.lease_id != release.get("leaseId"):
            violations.append(_violation("RELEASE_FENCE_MISMATCH",
                                           "slot release used a different lease",
                                           release.get("slotId", ""), release=release,
                                           event=event.fence_tuple()))
    stale_completion_codes = {
        Code.LATE_COMPLETION_STALE_SLOT,
        Code.LATE_COMPLETION_STALE_ATTEMPT,
    }
    stale_decisions = [
        decision for decision in coord.decisions
        if decision.code in stale_completion_codes and decision.kind == "DELIVER_COMPLETION"
    ]
    for decision in stale_decisions:
        event = next((event for event in coord.completions
                      if event.completion_id == decision.subject_id), None)
        if event is None:
            continue
        for release in coord.slot_release_log:
            if release.get("completionId") == event.completion_id and release.get("code") == Code.SLOT_RELEASED:
                violations.append(_violation(
                    "STALE_COMPLETION_RELEASED_OWN_SLOT",
                    "a fenced stale completion directly released a current lease",
                    event.completion_id, decision=decision.to_dict(), release=release))
    return violations


def check_recovery_deadlines(coord: RuntimeCoordinator) -> List[Violation]:
    violations: List[Violation] = []
    deadline = coord.limits.recovery_deadline_ms
    for metric in coord.recovery_metrics:
        if metric.get("wallElapsedMs", 0) > deadline:
            violations.append(_violation(
                "RECOVERY_WALL_DEADLINE_EXCEEDED", "recovery wall time exceeds 2s",
                metric.get("cpuId", ""), metric=metric))
        if metric.get("logicalElapsedMs", 0) > deadline:
            violations.append(_violation(
                "RECOVERY_LOGICAL_DEADLINE_EXCEEDED", "recovery logical window exceeds 2s",
                metric.get("cpuId", ""), metric=metric))
    return violations


def check_invariants(coord: RuntimeCoordinator, require_terminal: bool = False) -> List[Violation]:
    violations: List[Violation] = []
    violations.extend(check_memory_bounds(coord))
    violations.extend(check_request_lifecycle(coord, require_terminal=require_terminal))
    violations.extend(check_effect_idempotency(coord))
    violations.extend(check_slot_generations(coord))
    violations.extend(check_queue_bindings(coord))
    violations.extend(check_late_result_safety(coord))
    violations.extend(check_recovery_deadlines(coord))
    return violations
