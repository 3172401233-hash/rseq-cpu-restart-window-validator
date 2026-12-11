"""Generation-fenced multi-tenant task runtime coordinator."""

from __future__ import annotations

import functools
import hashlib
import json
import threading
import time
from collections import defaultdict
from dataclasses import asdict
from typing import Any, Dict, List, Optional, Tuple

from .bounded import BoundedLog, BoundedMap, BoundedQueue, FairQueue, estimate_bytes
from .errors import CapacityExceeded
from .limits import ResourceLimits
from .models import (
    AttemptRecord,
    AttemptState,
    CancellationRequest,
    CancellationState,
    CompletionEvent,
    Decision,
    ExternalEffect,
    MigrationRecord,
    MigrationState,
    QueueEntry,
    RecoverySnapshot,
    RequestPhase,
    RequestRecord,
    SlotLease,
    SlotRecord,
    SlotState,
    TenantRecord,
    CpuRecord,
    WorkerRecord,
    Violation,
)
from .errors import Code


def synchronized(method):
    @functools.wraps(method)
    def wrapper(self: "RuntimeCoordinator", *args: Any, **kwargs: Any) -> Any:
        with self._lock:
            return method(self, *args, **kwargs)

    return wrapper


class RuntimeCoordinator:
    """Deterministic safe runtime and validator oracle target."""

    def __init__(self, limits: Optional[ResourceLimits] = None):
        self.limits = limits or ResourceLimits()
        self.clock_ms = 0
        self._lock = threading.RLock()
        self._sequence = 0

        self.tenants = BoundedMap(
            "tenants", self.limits.tenants_max_items, 1_000_000, evict_oldest=False
        )
        self.cpus = BoundedMap(
            "cpus", self.limits.cpus_max_items, 1_000_000, evict_oldest=False
        )
        self.workers = BoundedMap(
            "workers", self.limits.workers_max_items, 2_000_000, evict_oldest=False
        )
        self.requests = BoundedMap(
            "requests", self.limits.requests_max_items, self.limits.requests_max_bytes
        )
        self.attempts = BoundedMap(
            "attempts", self.limits.attempts_max_items, self.limits.attempts_max_bytes
        )
        self.slots = BoundedMap(
            "slots", self.limits.slots_max_items, self.limits.slots_max_bytes
        )
        self.migrations = BoundedMap(
            "migration_records",
            self.limits.migration_records_max_items,
            self.limits.migration_records_max_bytes,
        )
        self.effects = BoundedMap(
            "external_effects",
            self.limits.effects_max_items,
            self.limits.effects_max_bytes,
        )
        self.admission = FairQueue(
            "global_admission",
            self.limits.admission_queue_max_items,
            self.limits.admission_queue_max_bytes,
            self.limits.admission_queue_max_items,
        )
        self.migration = FairQueue(
            "migration_backup",
            self.limits.migration_queue_max_items,
            self.limits.migration_queue_max_bytes,
            self.limits.migration_queue_per_tenant_items,
        )
        self.cpu_queues: Dict[str, BoundedQueue] = {}
        self.completions = BoundedLog(
            "completion_events",
            self.limits.completion_events_max_items,
            self.limits.completion_events_max_bytes,
        )
        self.cancellations = BoundedQueue(
            "cancellation_requests",
            self.limits.cancellation_requests_max_items,
            self.limits.cancellation_requests_max_bytes,
        )
        self.snapshots = BoundedLog(
            "recovery_snapshots",
            self.limits.recovery_snapshots_max_items,
            self.limits.recovery_snapshots_max_bytes,
        )
        self.audit = BoundedLog(
            "audit_decisions",
            self.limits.audit_max_items,
            self.limits.audit_max_bytes,
        )

        self.decisions: List[Decision] = []
        self.violations: List[Violation] = []
        self.security_events: List[Dict[str, Any]] = []
        self.slot_release_log: List[Dict[str, Any]] = []
        self.recovery_metrics: List[Dict[str, Any]] = []
        self.counters: Dict[str, int] = defaultdict(int)

    # ------------------------------------------------------------------
    # Basic helpers
    # ------------------------------------------------------------------

    def _next_id(self, prefix: str) -> str:
        self._sequence += 1
        return f"{prefix}-{self._sequence:05d}"

    def _time(self, at_ms: Optional[int]) -> int:
        if at_ms is None:
            return self.clock_ms
        value = int(at_ms)
        self.clock_ms = max(self.clock_ms, value)
        return value

    def _decision(
        self,
        at_ms: int,
        kind: str,
        subject_id: str,
        accepted: bool,
        code: str,
        message: str = "",
        **details: Any,
    ) -> Decision:
        decision = Decision(
            at_ms=at_ms,
            kind=kind,
            subject_id=str(subject_id),
            accepted=bool(accepted),
            code=code,
            message=message,
            details=details,
        )
        self.decisions.append(decision)
        try:
            self.audit.append_evict_oldest(decision)
        except CapacityExceeded:
            pass
        self.counters[code] += 1
        return decision

    def _violation(
        self, code: str, message: str, subject_id: str = "", at_ms: Optional[int] = None,
        **details: Any,
    ) -> Violation:
        violation = Violation(code=code, message=message, subject_id=subject_id,
                              at_ms=at_ms, details=details)
        self.violations.append(violation)
        return violation

    def memory_stats(self) -> Dict[str, Any]:
        stats: Dict[str, Any] = {
            "tenants": self.tenants.stats(),
            "cpus": self.cpus.stats(),
            "workers": self.workers.stats(),
            "requests": self.requests.stats(),
            "attempts": self.attempts.stats(),
            "slots": self.slots.stats(),
            "migrationRecords": self.migrations.stats(),
            "externalEffects": self.effects.stats(),
            "globalAdmissionQueue": self.admission.stats(),
            "migrationQueue": self.migration.stats(),
            "completionEvents": self.completions.stats(),
            "cancellationRequests": self.cancellations.stats(),
            "recoverySnapshots": self.snapshots.stats(),
            "auditDecisions": self.audit.stats(),
            "cpuQueues": {cid: queue.stats() for cid, queue in sorted(self.cpu_queues.items())},
        }
        return stats

    def terminal_latencies_ms(self) -> Dict[str, int]:
        result: Dict[str, int] = {}
        for request_id, request in self.requests.items():
            latency = request.terminal_latency_ms()
            if latency is not None:
                result[request_id] = latency
        return result

    # ------------------------------------------------------------------
    # Topology and tenants
    # ------------------------------------------------------------------

    @synchronized
    def register_tenant(self, tenant_id: str, weight: float = 1.0,
                        at_ms: Optional[int] = None) -> TenantRecord:
        at = self._time(at_ms)
        existing = self.tenants.get(tenant_id)
        if existing is not None:
            existing.weight = weight
            self.migration.set_weight(tenant_id, weight)
            return existing
        tenant = TenantRecord(tenant_id=tenant_id, weight=weight)
        self.tenants.put(tenant_id, tenant)
        self.migration.set_weight(tenant_id, weight)
        self._decision(at, "TENANT_REGISTERED", tenant_id, True, "TENANT_REGISTERED")
        return tenant

    @synchronized
    def add_cpu(
        self,
        cpu_id: str,
        at_ms: Optional[int] = None,
        slot_ids: Optional[List[str]] = None,
        worker_id: Optional[str] = None,
        slots: Optional[int] = None,
    ) -> CpuRecord:
        at = self._time(at_ms)
        if cpu_id in self.cpus:
            return self.cpus[cpu_id]
        cpu = CpuRecord(cpu_id=cpu_id, online=True, epoch=1, worker_id=worker_id)
        self.cpus.put(cpu_id, cpu)
        self.cpu_queues[cpu_id] = BoundedQueue(
            f"cpu-queue-{cpu_id}",
            self.limits.cpu_queue_max_items_per_cpu,
            self.limits.cpu_queue_max_bytes_per_cpu,
        )
        if worker_id:
            worker = WorkerRecord(worker_id=worker_id, cpu_id=cpu_id, generation=1,
                                 state="ACTIVE", started_at_ms=at)
            self.workers.put(worker_id, worker)
            cpu.worker_generation = worker.generation
        chosen_slots = slot_ids or [
            f"{cpu_id}-slot-{index + 1}" for index in range(slots or self.limits.slots_per_cpu)
        ]
        for slot_id in chosen_slots:
            if slot_id not in self.slots:
                self.slots.put(slot_id, SlotRecord(slot_id=slot_id, home_cpu_id=cpu_id))
        self._decision(at, "CPU_ADDED", cpu_id, True, Code.CPU_ADDED,
                       slots=chosen_slots, workerId=worker_id)
        return cpu

    @synchronized
    def add_slot(self, slot_id: str, home_cpu_id: Optional[str] = None) -> SlotRecord:
        if slot_id not in self.slots:
            self.slots.put(slot_id, SlotRecord(slot_id=slot_id, home_cpu_id=home_cpu_id))
        return self.slots[slot_id]

    @synchronized
    def replace_worker(self, old_worker_id: str, new_worker_id: str,
                        cpu_id: str, at_ms: Optional[int] = None) -> Decision:
        at = self._time(at_ms)
        old = self.workers.get(old_worker_id)
        if old is not None:
            old.state = "REPLACED"
        worker = WorkerRecord(worker_id=new_worker_id, cpu_id=cpu_id, generation=1,
                              state="ACTIVE", started_at_ms=at)
        self.workers.put(new_worker_id, worker)
        cpu = self.cpus.get(cpu_id)
        if cpu is not None:
            cpu.worker_id = new_worker_id
            cpu.worker_generation = 1
        return self._decision(at, "WORKER_REPLACED", new_worker_id, True,
                               Code.WORKER_REPLACED, oldWorkerId=old_worker_id, cpuId=cpu_id)

    @synchronized
    def restart_worker(self, worker_id: str, at_ms: Optional[int] = None) -> Decision:
        at = self._time(at_ms)
        worker = self.workers.get(worker_id)
        if worker is None:
            return self._decision(at, "WORKER_RESTART", worker_id, False,
                                  "WORKER_NOT_FOUND")
        worker.generation += 1
        worker.state = "ACTIVE"
        worker.crashed_at_ms = None
        cpu = self.cpus.get(worker.cpu_id)
        if cpu is not None and cpu.worker_id == worker_id:
            cpu.worker_generation = worker.generation
        return self._decision(at, "WORKER_RESTARTED", worker_id, True,
                              "WORKER_RESTARTED_GENERATION", generation=worker.generation)

    # ------------------------------------------------------------------
    # Admission and fair queue movement
    # ------------------------------------------------------------------

    @synchronized
    def admit(
        self,
        request_id: str,
        tenant_id: str,
        task_name: str = "task",
        at_ms: Optional[int] = None,
        effect_key: Optional[str] = None,
        operation: str = "write_external_state",
        payload_digest: str = "sha256:empty",
    ) -> Decision:
        at = self._time(at_ms)
        if request_id in self.requests:
            existing = self.requests[request_id]
            return self._decision(at, "REQUEST_ADMIT", request_id, True,
                                  Code.DUPLICATE_ADMISSION,
                                  "stable request id is idempotent",
                                  phase=existing.phase)
        if tenant_id not in self.tenants:
            self.register_tenant(tenant_id, at_ms=at)
        tenant = self.tenants[tenant_id]
        key = effect_key or f"effect:{request_id}:{operation}"
        request = RequestRecord(
            request_id=request_id,
            tenant_id=tenant_id,
            task_name=task_name,
            effect_key=key,
            operation=operation,
            payload_digest=payload_digest,
            admitted_at_ms=at,
            phase=RequestPhase.QUEUED_GLOBAL.value,
        )
        try:
            self.requests.put(request_id, request)
        except CapacityExceeded as exc:
            tenant.last_reject_code = Code.CAPACITY_EXCEEDED
            return self._decision(at, "REQUEST_ADMIT", request_id, False,
                                  Code.CAPACITY_EXCEEDED, str(exc))
        tenant.admitted += 1
        entry = QueueEntry(
            entry_id=self._next_id("entry"),
            request_id=request_id,
            tenant_id=tenant_id,
            task_name=task_name,
            enqueued_at_ms=at,
            source="global_admission",
            weight=tenant.weight,
        )
        accepted, reason = self.admission.add(entry)
        if not accepted:
            self.requests.pop(request_id)
            tenant.admitted -= 1
            code = Code.ADMISSION_QUEUE_FULL if reason == "GLOBAL_QUEUE_FULL" else Code.CAPACITY_EXCEEDED
            tenant.last_reject_code = code
            return self._decision(at, "REQUEST_ADMIT", request_id, False, code, reason)
        request.add_event(at, Code.ADMITTED, "global admission queue")
        return self._decision(at, "REQUEST_ADMIT", request_id, True, Code.ADMITTED,
                              taskName=task_name, tenantId=tenant_id,
                              effectKey=key, entryId=entry.entry_id)

    def _place_entry_on_cpu(self, entry: QueueEntry, at_ms: int,
                            preferred_cpu_id: Optional[str] = None) -> Optional[str]:
        candidates = [cpu for cpu in self.cpus.values() if cpu.online]
        if preferred_cpu_id is not None:
            preferred = [cpu for cpu in candidates if cpu.cpu_id == preferred_cpu_id]
            if not preferred:
                return None
            candidates = preferred
        else:
            candidates.sort(key=lambda cpu: (len(self.cpu_queues[cpu.cpu_id]), cpu.cpu_id))
        size = estimate_bytes(entry)
        for cpu in candidates:
            queue = self.cpu_queues[cpu.cpu_id]
            if len(queue) >= queue.max_items or queue.total_bytes + size > queue.max_bytes:
                continue
            if queue.offer(entry, size):
                request = self.requests.get(entry.request_id)
                if request is not None and request.phase not in {
                    RequestPhase.CANCELLED.value, RequestPhase.FAILED.value,
                    RequestPhase.SUCCEEDED.value, RequestPhase.IN_DOUBT.value,
                }:
                    request.phase = RequestPhase.QUEUED_CPU.value
                    request.add_event(at_ms, "MOVED_TO_CPU_QUEUE", cpu.cpu_id)
                return cpu.cpu_id
        return None

    @synchronized
    def schedule_admissions(self, at_ms: Optional[int] = None,
                            max_tasks: Optional[int] = None,
                            cpu_id: Optional[str] = None) -> List[Decision]:
        at = self._time(at_ms)
        results: List[Decision] = []
        processed = 0
        while len(self.admission) > 0 and (max_tasks is None or processed < max_tasks):
            entry = self.admission.pop(at)
            if entry is None:
                break
            request = self.requests.get(entry.request_id)
            if request is None:
                self._violation("ADMISSION_ENTRY_WITHOUT_REQUEST",
                                "admission queue entry has no request", entry.entry_id, at)
                continue
            if request.is_terminal:
                request.add_event(at, "SKIP_TERMINAL_ADMISSION_ENTRY", request.phase)
                results.append(self._decision(
                    at, "SCHEDULE_ADMISSION", entry.request_id, True,
                    "TERMINAL_QUEUE_ENTRY_DISCARDED", tenantId=entry.tenant_id,
                    terminalOutcome=request.terminal_outcome))
                continue
            target_cpu = self._place_entry_on_cpu(entry, at, cpu_id)
            processed += 1
            if target_cpu is None:
                self.admission.add(entry)
                results.append(self._decision(
                    at, "SCHEDULE_ADMISSION", entry.request_id, False,
                    Code.CPU_QUEUE_FULL, "no online CPU queue has capacity",
                    tenantId=entry.tenant_id))
                break
            results.append(self._decision(
                at, "SCHEDULE_ADMISSION", entry.request_id, True,
                "ADMISSION_MOVED_TO_CPU_QUEUE", cpuId=target_cpu,
                tenantId=entry.tenant_id, waitMs=at - entry.enqueued_at_ms))
        return results

    @synchronized
    def schedule_migration(self, at_ms: Optional[int] = None,
                           max_tasks: Optional[int] = None,
                           cpu_id: Optional[str] = None) -> List[Decision]:
        at = self._time(at_ms)
        results: List[Decision] = []
        processed = 0
        while len(self.migration) > 0 and (max_tasks is None or processed < max_tasks):
            entry = self.migration.pop(at)
            if entry is None:
                break
            request = self.requests.get(entry.request_id)
            if request is None:
                self._violation("MIGRATION_ENTRY_WITHOUT_REQUEST",
                                "migration queue entry has no request", entry.entry_id, at)
                continue
            if request.is_terminal:
                request.add_event(at, "SKIP_TERMINAL_MIGRATION_ENTRY", request.phase)
                results.append(self._decision(
                    at, "SCHEDULE_MIGRATION", entry.request_id, True,
                    "TERMINAL_QUEUE_ENTRY_DISCARDED", tenantId=entry.tenant_id,
                    terminalOutcome=request.terminal_outcome))
                continue
            target_cpu = self._place_entry_on_cpu(entry, at, cpu_id)
            processed += 1
            if target_cpu is None:
                self.migration.add(entry)
                results.append(self._decision(
                    at, "SCHEDULE_MIGRATION", entry.request_id, False,
                    Code.CPU_QUEUE_FULL, "migration backup cannot enter CPU queue",
                    tenantId=entry.tenant_id))
                break
            request.phase = RequestPhase.QUEUED_CPU.value
            request.add_event(at, "MIGRATION_TO_CPU_QUEUE", target_cpu)
            latest = self._latest_migration(entry.request_id)
            if latest is not None:
                latest.state = MigrationState.IN_FLIGHT.value
                latest.updated_at_ms = at
                latest.attempts += 1
            tenant = self.tenants.get(entry.tenant_id)
            if tenant is not None:
                tenant.schedule_count += 1
            results.append(self._decision(
                at, "SCHEDULE_MIGRATION", entry.request_id, True,
                Code.FAIR_SCHEDULED, "fair migration selection",
                cpuId=target_cpu, tenantId=entry.tenant_id,
                migrationSeq=entry.migration_seq,
                waitMs=at - entry.enqueued_at_ms))
        return results

    def _latest_migration(self, request_id: str) -> Optional[MigrationRecord]:
        candidates = [m for m in self.migrations.values() if m.request_id == request_id]
        if not candidates:
            return None
        return max(candidates, key=lambda m: (m.created_at_ms, m.migration_seq))

    def _find_free_slot(self, cpu_id: Optional[str] = None) -> Optional[SlotRecord]:
        free = [slot for slot in self.slots.values() if slot.state == SlotState.FREE.value]
        if cpu_id is not None:
            preferred = [slot for slot in free if slot.home_cpu_id == cpu_id]
            if preferred:
                free = preferred
        free.sort(key=lambda slot: (slot.home_cpu_id or "", slot.slot_id))
        return free[0] if free else None

    def _start_attempt(
        self, request: RequestRecord, cpu: CpuRecord, slot: SlotRecord,
        at_ms: int, kind: str = "EXECUTION",
    ) -> Tuple[AttemptRecord, SlotLease]:
        request.attempt_seq += 1
        sequence = request.attempt_seq
        worker_id = cpu.worker_id or f"worker-{cpu.cpu_id}"
        worker_generation = cpu.worker_generation or 1
        lease = SlotLease(
            lease_id=self._next_id("lease"),
            slot_id=slot.slot_id,
            slot_generation=slot.generation + 1,
            request_id=request.request_id,
            tenant_id=request.tenant_id,
            attempt_id=self._next_id("att"),
            attempt_seq=sequence,
            cpu_id=cpu.cpu_id,
            cpu_epoch=cpu.epoch,
            worker_id=worker_id,
            worker_generation=worker_generation,
            started_at_ms=at_ms,
        )
        slot.allocate(lease)
        slot.home_cpu_id = cpu.cpu_id
        attempt = AttemptRecord(
            attempt_id=lease.attempt_id,
            request_id=request.request_id,
            tenant_id=request.tenant_id,
            attempt_seq=sequence,
            kind=kind,
            cpu_id=cpu.cpu_id,
            cpu_epoch=cpu.epoch,
            worker_id=worker_id,
            worker_generation=worker_generation,
            slot_id=slot.slot_id,
            slot_generation=lease.slot_generation,
            lease_id=lease.lease_id,
            started_at_ms=at_ms,
            state=AttemptState.RUNNING.value,
        )
        self.attempts.put(attempt.attempt_id, attempt)
        request.current_attempt_id = attempt.attempt_id
        request.phase = RequestPhase.RUNNING.value
        request.add_event(at_ms, Code.DISPATCHED,
                          f"{cpu.cpu_id}:{slot.slot_id}:gen{lease.slot_generation}")
        tenant = self.tenants.get(request.tenant_id)
        if tenant is not None:
            tenant.schedule_count += 1
        return attempt, lease

    @synchronized
    def dispatch_cpu(self, cpu_id: str, at_ms: Optional[int] = None,
                     max_tasks: Optional[int] = None) -> List[Decision]:
        at = self._time(at_ms)
        cpu = self.cpus.get(cpu_id)
        queue = self.cpu_queues.get(cpu_id)
        results: List[Decision] = []
        if cpu is None or queue is None:
            return results
        dispatched = 0
        while len(queue) > 0 and (max_tasks is None or dispatched < max_tasks):
            entry = queue.peek()
            request = self.requests.get(entry.request_id)
            if request is None:
                queue.popleft()
                self._violation("CPU_QUEUE_ENTRY_WITHOUT_REQUEST",
                                "CPU queue entry has no request", entry.entry_id, at)
                continue
            if request.is_terminal:
                queue.popleft()
                request.add_event(at, "SKIP_TERMINAL_CPU_QUEUE_ENTRY", request.phase)
                continue
            slot = self._find_free_slot(cpu_id)
            if slot is None:
                results.append(self._decision(
                    at, "DISPATCH_CPU", cpu_id, False, "NO_FREE_SLOT",
                    "all execution slots are leased or fenced", pending=len(queue)))
                break
            queue.popleft()
            attempt, lease = self._start_attempt(request, cpu, slot, at)
            dispatched += 1
            results.append(self._decision(
                at, "DISPATCH_CPU", request.request_id, True, Code.DISPATCHED,
                cpuId=cpu_id, slotId=slot.slot_id, slotGeneration=lease.slot_generation,
                leaseId=lease.lease_id, attemptId=attempt.attempt_id,
                tenantId=request.tenant_id))
        return results

    # ------------------------------------------------------------------
    # External effects and completion fencing
    # ------------------------------------------------------------------

    def _apply_effect(
        self, request: RequestRecord, attempt: AttemptRecord, at_ms: int,
        payload_digest: str,
    ) -> Tuple[ExternalEffect, bool]:
        existing = self.effects.get(request.effect_key)
        if existing is not None:
            existing.application_count += 1
            if (existing.request_id != request.request_id
                    or existing.tenant_id != request.tenant_id
                    or existing.operation != request.operation
                    or existing.payload_digest != payload_digest):
                self._violation(
                    "EFFECT_KEY_IDENTITY_CONFLICT",
                    f"effect key {request.effect_key} reused with different identity",
                    request.request_id, at_ms,
                    existing=existing.to_dict(), incoming=request.to_dict(),
                )
            return existing, False
        effect = ExternalEffect(
            effect_key=request.effect_key,
            effect_id=f"ext-{request.request_id}-{request.operation}",
            request_id=request.request_id,
            tenant_id=request.tenant_id,
            operation=request.operation,
            payload_digest=payload_digest,
            committed_at_ms=at_ms,
            first_attempt_id=attempt.attempt_id,
        )
        self.effects.put(request.effect_key, effect)
        return effect, True

    @synchronized
    def execute_attempt(
        self, attempt_id: str, at_ms: Optional[int] = None,
        outcome: str = "COMMITTED", fail_code: Optional[str] = None,
        payload_digest: str = "sha256:empty",
    ) -> Decision:
        at = self._time(at_ms)
        attempt = self.attempts.get(attempt_id)
        if attempt is None:
            return self._decision(at, "EXECUTE", attempt_id, False, "ATTEMPT_NOT_FOUND")
        request = self.requests.get(attempt.request_id)
        if request is None:
            return self._decision(at, "EXECUTE", attempt_id, False, "REQUEST_NOT_FOUND")
        if attempt.state != AttemptState.RUNNING.value:
            return self._decision(at, "EXECUTE", attempt_id, False,
                                  "ATTEMPT_FENCE_NOT_RUNNING",
                                  attemptState=attempt.state)
        attempt.external_calls += 1
        if outcome == "COMMITTED":
            effect, created = self._apply_effect(request, attempt, at, payload_digest)
            attempt.state = AttemptState.EFFECT_COMMITTED.value
            attempt.ended_at_ms = at
            attempt.external_effect_id = effect.effect_id
            request.external_effect_committed = True
            request.external_effect_id = effect.effect_id
            request.phase = RequestPhase.EFFECT_COMMITTED.value
            code = Code.EXTERNAL_EFFECT_COMMITTED if created else Code.EXTERNAL_EFFECT_DEDUP
            request.add_event(at, code, effect.effect_id)
            return self._decision(
                at, "EXECUTE_EXTERNAL", request.request_id, True, code,
                attemptId=attempt.attempt_id, effectKey=request.effect_key,
                effectId=effect.effect_id, applicationCount=effect.application_count,
                created=created)
        if outcome == "COMMITTED_RESPONSE_LOST":
            effect, created = self._apply_effect(request, attempt, at, payload_digest)
            attempt.state = AttemptState.UNKNOWN.value
            attempt.ended_at_ms = at
            attempt.result_code = "COMPLETION_RESPONSE_LOST_AFTER_COMMIT"
            attempt.external_effect_id = effect.effect_id
            request.external_effect_committed = True
            request.external_effect_id = effect.effect_id
            request.phase = RequestPhase.RECOVERING.value
            request.resolution = "UNKNOWN_EXECUTION"
            request.add_event(at, Code.EXTERNAL_OUTCOME_UNKNOWN,
                              f"effect {effect.effect_id} committed but response lost")
            return self._decision(
                at, "EXECUTE_EXTERNAL", request.request_id, True,
                Code.EXTERNAL_OUTCOME_UNKNOWN,
                attemptId=attempt.attempt_id, effectKey=request.effect_key,
                effectId=effect.effect_id, created=created,
                message="commit is recorded; completion response is unknown")
        if outcome == "FAILED":
            attempt.state = AttemptState.FAILED.value
            attempt.ended_at_ms = at
            attempt.result_code = fail_code or "EXTERNAL_OPERATION_FAILED"
            prior_effect = self.effects.get(request.effect_key)
            if prior_effect is not None:
                resolved = self._terminate_request(
                    request, RequestPhase.SUCCEEDED, at, Code.RECONCILED_EFFECT,
                    f"prior committed effect {prior_effect.effect_id} overrides retry failure")
                if resolved:
                    tenant = self.tenants.get(request.tenant_id)
                    if tenant is not None:
                        tenant.succeeded += 1
                failed_slot = self.slots.get(attempt.slot_id or "")
                if (failed_slot is not None and failed_slot.lease is not None
                        and failed_slot.lease.attempt_id == attempt.attempt_id
                        and failed_slot.state == SlotState.LEASED.value):
                    self._release_slot(failed_slot, at, request.request_id,
                                       completionId=None, reason="prior_effect_reconciled")
                return self._decision(
                    at, "EXECUTE_EXTERNAL", request.request_id, True,
                    Code.RECONCILED_EFFECT,
                    "a later retry failure cannot override an already confirmed effect",
                    attemptId=attempt.attempt_id, effectId=prior_effect.effect_id)
            self._terminate_request(
                request, RequestPhase.FAILED, at, Code.EXTERNAL_EXECUTION_FAILED,
                fail_code or "EXTERNAL_OPERATION_FAILED")
            tenant = self.tenants.get(request.tenant_id)
            if tenant is not None:
                tenant.failed += 1
            failed_slot = self.slots.get(attempt.slot_id or "")
            if (
                failed_slot is not None and failed_slot.lease is not None
                and failed_slot.lease.attempt_id == attempt.attempt_id
                and failed_slot.state == SlotState.LEASED.value
            ):
                self._release_slot(failed_slot, at, request.request_id,
                                   completionId=None, reason="external_failure_terminal")
            return self._decision(at, "EXECUTE_EXTERNAL", request.request_id, False,
                                  Code.EXTERNAL_EXECUTION_FAILED,
                                  attemptId=attempt.attempt_id,
                                  reason=attempt.result_code)
        if outcome == "UNKNOWN":
            attempt.state = AttemptState.UNKNOWN.value
            attempt.ended_at_ms = at
            attempt.result_code = "EXECUTION_OUTCOME_UNKNOWN"
            request.phase = RequestPhase.RECOVERING.value
            request.resolution = "UNKNOWN_EXECUTION"
            request.add_event(at, Code.EXTERNAL_OUTCOME_UNKNOWN,
                              "response lost; effect existence not yet established")
            return self._decision(at, "EXECUTE_EXTERNAL", request.request_id, True,
                                  Code.EXTERNAL_OUTCOME_UNKNOWN,
                                  attemptId=attempt.attempt_id,
                                  message="outcome is explicitly in doubt")
        raise ValueError(f"unknown execution outcome: {outcome}")

    def _terminate_request(
        self, request: RequestRecord, phase: RequestPhase, at_ms: int,
        code: str, reason: Optional[str] = None,
    ) -> bool:
        if request.is_terminal:
            return False
        request.phase = phase.value
        request.terminal_outcome = phase.value
        request.terminal_at_ms = at_ms
        request.terminal_code = code
        request.terminal_reason = reason
        request.add_event(at_ms, code, reason or phase.value)
        self._purge_request_queues(request.request_id)
        return True

    def _purge_request_queues(self, request_id: str) -> None:
        self.admission.remove_request(request_id)
        self.migration.remove_request(request_id)
        self._remove_cpu_queue_entries(request_id)

    def _release_slot(self, slot: SlotRecord, at_ms: int, subject_id: str,
                      code: str = Code.SLOT_RELEASED, **details: Any) -> Decision:
        lease = slot.lease
        lease_id = lease.lease_id if lease else None
        request_id = lease.request_id if lease else subject_id
        slot.reclaim()
        self.slot_release_log.append({
            "atMs": at_ms, "slotId": slot.slot_id, "leaseId": lease_id,
            "requestId": request_id, "code": code, **details,
        })
        return self._decision(at_ms, "RELEASE_SLOT", slot.slot_id, True, code,
                              leaseId=lease_id, requestId=request_id, **details)

    @synchronized
    def create_completion(
        self, attempt_id: str, result: str = "SUCCEEDED", at_ms: Optional[int] = None,
        code: Optional[str] = None, source_queue: str = "worker",
        completion_id: Optional[str] = None,
    ) -> CompletionEvent:
        at = self._time(at_ms)
        attempt = self.attempts[attempt_id]
        request = self.requests[attempt.request_id]
        event = CompletionEvent(
            completion_id=completion_id or self._next_id("comp"),
            request_id=request.request_id,
            tenant_id=request.tenant_id,
            attempt_id=attempt.attempt_id,
            attempt_seq=attempt.attempt_seq,
            result=result,
            code=code or (
                "COMPLETION_SUCCEEDED" if result == "SUCCEEDED" else "COMPLETION_FAILED"
            ),
            at_ms=at,
            cpu_id=attempt.cpu_id or "unknown",
            cpu_epoch=attempt.cpu_epoch or 0,
            worker_id=attempt.worker_id or "unknown",
            worker_generation=attempt.worker_generation or 0,
            slot_id=attempt.slot_id or "unknown",
            slot_generation=attempt.slot_generation or 0,
            lease_id=attempt.lease_id or "unknown",
            effect_key=request.effect_key,
            external_effect_id=attempt.external_effect_id or request.external_effect_id,
            payload_digest=request.payload_digest,
            source_queue=source_queue,
        )
        self.completions.append_evict_oldest(event)
        return event

    @synchronized
    def deliver_completion(self, event: CompletionEvent,
                           at_ms: Optional[int] = None) -> Decision:
        at = self._time(at_ms if at_ms is not None else event.at_ms)
        request = self.requests.get(event.request_id)
        if request is None:
            return self._decision(at, "DELIVER_COMPLETION", event.completion_id, False,
                                  "COMPLETION_UNKNOWN_REQUEST",
                                  requestId=event.request_id)
        if event.tenant_id != request.tenant_id:
            self._violation("COMPLETION_TENANT_MISMATCH",
                            "completion tenant differs from request tenant",
                            event.completion_id, at, event=event.to_dict())
            return self._decision(at, "DELIVER_COMPLETION", event.completion_id, False,
                                  "COMPLETION_TENANT_MISMATCH")
        slot = self.slots.get(event.slot_id)
        slot_matches = bool(slot is not None and slot.matches_completion(event))
        current_slot_request = slot.lease.request_id if slot and slot.lease else None

        if request.is_terminal:
            if slot is not None and not slot_matches:
                return self._decision(
                    at, "DELIVER_COMPLETION", event.completion_id, True,
                    Code.LATE_COMPLETION_STALE_SLOT,
                    "late completion fenced by slot generation; current slot untouched",
                    requestId=request.request_id, slotId=event.slot_id,
                    eventSlotGeneration=event.slot_generation,
                    currentSlotGeneration=slot.generation,
                    currentSlotRequestId=current_slot_request,
                    terminalOutcome=request.terminal_outcome)
            return self._decision(
                at, "DELIVER_COMPLETION", event.completion_id, True,
                Code.COMPLETION_DUPLICATE,
                "terminal request receives idempotent duplicate completion",
                requestId=request.request_id, terminalOutcome=request.terminal_outcome,
                slotMatch=slot_matches)

        current_attempt = request.current_attempt_id == event.attempt_id
        confirmed_effect = self.effects.get(event.effect_key) is not None
        if confirmed_effect and not request.external_effect_committed:
            effect = self.effects[event.effect_key]
            request.external_effect_committed = True
            request.external_effect_id = effect.effect_id
        if confirmed_effect and not request.is_terminal and event.result != "SUCCEEDED":
            self._terminate_request(
                request, RequestPhase.SUCCEEDED, at, Code.RECONCILED_EFFECT,
                f"confirmed effect overrides completion result={event.result}")
            accepted_attempt = self.attempts.get(event.attempt_id)
            if accepted_attempt is not None:
                accepted_attempt.state = AttemptState.SUCCEEDED.value
                accepted_attempt.ended_at_ms = at
            tenant = self.tenants.get(request.tenant_id)
            if tenant is not None:
                tenant.succeeded += 1
            if slot is not None and slot_matches:
                self._release_slot(slot, at, event.request_id,
                                   completionId=event.completion_id,
                                   attemptId=event.attempt_id,
                                   reconciledOverResult=event.result)
            return self._decision(
                at, "DELIVER_COMPLETION", event.completion_id, True,
                Code.RECONCILED_EFFECT,
                "confirmed external effect makes late failure/unknown completion irrelevant",
                requestId=request.request_id, attemptId=event.attempt_id,
                eventResult=event.result, slotMatch=slot_matches)

        if event.result == "SUCCEEDED" and (
            (current_attempt and slot_matches) or confirmed_effect
        ):
            if confirmed_effect and not request.external_effect_committed:
                effect = self.effects[event.effect_key]
                request.external_effect_committed = True
                request.external_effect_id = effect.effect_id
            self._terminate_request(request, RequestPhase.SUCCEEDED, at,
                                    Code.COMPLETION_ACCEPTED, event.code)
            accepted_attempt = self.attempts.get(event.attempt_id)
            if accepted_attempt is not None and accepted_attempt.state not in {
                AttemptState.SUCCEEDED.value, AttemptState.CANCELLED.value,
                AttemptState.FAILED.value,
            }:
                accepted_attempt.state = AttemptState.SUCCEEDED.value
                accepted_attempt.ended_at_ms = at
            tenant = self.tenants.get(request.tenant_id)
            if tenant is not None:
                tenant.succeeded += 1
            if slot is not None and slot_matches:
                self._release_slot(slot, at, event.request_id,
                                   completionId=event.completion_id,
                                   attemptId=event.attempt_id)
            return self._decision(
                at, "DELIVER_COMPLETION", event.completion_id, True,
                Code.COMPLETION_ACCEPTED, "completion linearized to one terminal success",
                requestId=request.request_id, attemptId=event.attempt_id,
                slotMatch=slot_matches, effectConfirmed=confirmed_effect)

        if event.result == "FAILED" and current_attempt and slot_matches:
            self._terminate_request(request, RequestPhase.FAILED, at,
                                    Code.COMPLETION_ACCEPTED, event.code)
            failed_attempt = self.attempts.get(event.attempt_id)
            if failed_attempt is not None:
                failed_attempt.state = AttemptState.FAILED.value
                failed_attempt.ended_at_ms = at
            tenant = self.tenants.get(request.tenant_id)
            if tenant is not None:
                tenant.failed += 1
            if slot is not None:
                self._release_slot(slot, at, event.request_id,
                                   completionId=event.completion_id)
            return self._decision(at, "DELIVER_COMPLETION", event.completion_id, True,
                                  Code.COMPLETION_ACCEPTED, "failure completion accepted",
                                  requestId=request.request_id)

        stale_code = (
            Code.LATE_COMPLETION_STALE_SLOT if slot is not None and not slot_matches
            else Code.LATE_COMPLETION_STALE_ATTEMPT
        )
        self.security_events.append({
            "type": "stale_completion_ignored", "atMs": at,
            "completionId": event.completion_id, "code": stale_code,
            "requestId": request.request_id,
            "currentAttemptId": request.current_attempt_id,
            "slotMatch": slot_matches, "currentSlotRequestId": current_slot_request,
        })
        return self._decision(at, "DELIVER_COMPLETION", event.completion_id, True,
                              stale_code, "stale completion ignored by generation fence",
                              requestId=request.request_id, attemptId=event.attempt_id,
                              slotMatch=slot_matches,
                              currentSlotGeneration=slot.generation if slot else None,
                              currentSlotRequestId=current_slot_request)

    # ------------------------------------------------------------------
    # Cancellation fencing
    # ------------------------------------------------------------------

    @synchronized
    def enqueue_cancellation(self, cancellation: CancellationRequest) -> Decision:
        at = cancellation.at_ms
        if not self.cancellations.offer(cancellation):
            return self._decision(at, "CANCEL_ENQUEUE", cancellation.cancel_id, False,
                                  "CANCELLATION_QUEUE_FULL")
        request = self.requests.get(cancellation.target_request_id)
        if request is not None:
            request.cancellation_request_id = cancellation.cancel_id
        return self._decision(at, "CANCEL_ENQUEUE", cancellation.cancel_id, True,
                              Code.CANCELLATION_QUEUED,
                              targetRequestId=cancellation.target_request_id,
                              tenantId=cancellation.tenant_id,
                              taskName=cancellation.task_name)

    @synchronized
    def process_cancellations(self, at_ms: Optional[int] = None) -> List[Decision]:
        at = self._time(at_ms)
        results: List[Decision] = []
        while len(self.cancellations) > 0:
            cancellation = self.cancellations.popleft()
            results.append(self.deliver_cancellation(cancellation, at))
        return results

    @synchronized
    def deliver_cancellation(self, cancellation: CancellationRequest,
                            at_ms: Optional[int] = None) -> Decision:
        at = self._time(at_ms if at_ms is not None else cancellation.at_ms)
        request = self.requests.get(cancellation.target_request_id)
        if request is None:
            return self._decision(at, "DELIVER_CANCEL", cancellation.cancel_id, False,
                                  "CANCELLATION_TARGET_UNKNOWN",
                                  targetRequestId=cancellation.target_request_id)
        if cancellation.tenant_id != request.tenant_id:
            self._violation("CANCELLATION_TENANT_MISMATCH",
                            "cancellation tenant does not match request tenant",
                            cancellation.cancel_id, at)
            return self._decision(at, "DELIVER_CANCEL", cancellation.cancel_id, False,
                                  "CANCELLATION_TENANT_MISMATCH")

        if request.is_terminal:
            cancellation.state = CancellationState.DUPLICATE_TERMINAL.value
            cancellation.delivered_at_ms = at
            cancellation.code = Code.CANCELLATION_ALREADY_TERMINAL
            return self._decision(at, "DELIVER_CANCEL", cancellation.cancel_id, True,
                                  Code.CANCELLATION_ALREADY_TERMINAL,
                                  targetRequestId=request.request_id,
                                  terminalOutcome=request.terminal_outcome)

        if cancellation.target_lease_id and cancellation.target_slot_id:
            slot = self.slots.get(cancellation.target_slot_id)
            matches = bool(slot is not None and slot.matches_cancellation(
                request.request_id,
                cancellation.target_attempt_id or request.current_attempt_id or "",
                cancellation.target_lease_id,
                cancellation.target_slot_generation or 0,
                cancellation.target_cpu_epoch or 0,
                cancellation.target_worker_generation or 0,
            ))
            if not matches:
                cancellation.state = CancellationState.REJECTED_FENCE.value
                cancellation.delivered_at_ms = at
                cancellation.code = Code.CANCELLATION_FENCE_STALE
                current_request = slot.lease.request_id if slot and slot.lease else None
                self.security_events.append({
                    "type": "stale_cancellation_fenced", "atMs": at,
                    "cancelId": cancellation.cancel_id,
                    "targetRequestId": request.request_id,
                    "targetSlotId": cancellation.target_slot_id,
                    "currentSlotRequestId": current_request,
                    "currentSlotGeneration": slot.generation if slot else None,
                })
                return self._decision(at, "DELIVER_CANCEL", cancellation.cancel_id, True,
                                      Code.CANCELLATION_FENCE_STALE,
                                      "cancellation fence mismatch; no task state changed",
                                      targetRequestId=request.request_id,
                                      targetSlotId=cancellation.target_slot_id,
                                      currentSlotRequestId=current_request)

        if request.external_effect_committed or self.effects.get(request.effect_key) is not None:
            cancellation.state = CancellationState.BLOCKED_EFFECT.value
            cancellation.delivered_at_ms = at
            cancellation.code = Code.CANCELLATION_BLOCKED_BY_COMMITTED_EFFECT
            effect = self.effects.get(request.effect_key)
            if effect is not None and not request.external_effect_committed:
                request.external_effect_committed = True
                request.external_effect_id = effect.effect_id
            self._terminate_request(request, RequestPhase.SUCCEEDED, at,
                                    Code.CANCELLATION_BLOCKED_BY_COMMITTED_EFFECT,
                                    "committed external effect cannot be cancelled")
            tenant = self.tenants.get(request.tenant_id)
            if tenant is not None:
                tenant.succeeded += 1
            self._reclaim_request_slots(request.request_id, at)
            self.admission.remove_request(request.request_id)
            self.migration.remove_request(request.request_id)
            self._remove_cpu_queue_entries(request.request_id)
            return self._decision(at, "DELIVER_CANCEL", cancellation.cancel_id, True,
                                  Code.CANCELLATION_BLOCKED_BY_COMMITTED_EFFECT,
                                  "effect already committed; request resolves success")

        cancellation.state = CancellationState.APPLIED.value
        cancellation.delivered_at_ms = at
        cancellation.code = Code.CANCELLATION_APPLIED
        if request.current_attempt_id:
            attempt = self.attempts.get(request.current_attempt_id)
            if attempt is not None and attempt.state == AttemptState.RUNNING.value:
                attempt.state = AttemptState.CANCELLED.value
                attempt.ended_at_ms = at
        self._reclaim_request_slots(request.request_id, at, release_current=True)
        self.admission.remove_request(request.request_id)
        self.migration.remove_request(request.request_id)
        self._remove_cpu_queue_entries(request.request_id)
        self._terminate_request(request, RequestPhase.CANCELLED, at,
                                Code.CANCELLATION_APPLIED, cancellation.reason)
        tenant = self.tenants.get(request.tenant_id)
        if tenant is not None:
            tenant.cancelled += 1
        return self._decision(at, "DELIVER_CANCEL", cancellation.cancel_id, True,
                              Code.CANCELLATION_APPLIED,
                              targetRequestId=request.request_id,
                              taskName=cancellation.task_name)

    def _remove_cpu_queue_entries(self, request_id: str) -> None:
        for queue in self.cpu_queues.values():
            queue.remove_if(lambda entry: getattr(entry, "request_id", None) == request_id)

    def _reclaim_request_slots(self, request_id: str, at_ms: int,
                                release_current: bool = False) -> None:
        for slot in self.slots.values():
            lease = slot.lease
            if lease is None or lease.request_id != request_id:
                continue
            if slot.state == SlotState.FENCED.value or (
                release_current and slot.state == SlotState.LEASED.value
            ):
                slot.reclaim()
                self.slot_release_log.append({
                    "atMs": at_ms, "slotId": slot.slot_id, "leaseId": lease.lease_id,
                    "requestId": request_id, "code": "SLOT_RECLAIMED_AFTER_TERMINAL",
                })

    # ------------------------------------------------------------------
    # CPU offline, crash, migration and recovery
    # ------------------------------------------------------------------

    def _snapshot_for_cpu(self, cpu: CpuRecord, at_ms: int, kind: str) -> RecoverySnapshot:
        request_ids: List[str] = []
        queue = self.cpu_queues.get(cpu.cpu_id)
        if queue is not None:
            for entry in queue:
                if entry.request_id not in request_ids:
                    request_ids.append(entry.request_id)
        migration_ids: List[str] = []
        for slot in self.slots.values():
            lease = slot.lease
            if lease is not None and lease.cpu_id == cpu.cpu_id and lease.request_id:
                if lease.request_id not in request_ids:
                    request_ids.append(lease.request_id)
        for migration in self.migrations.values():
            if migration.from_cpu_id == cpu.cpu_id and migration.migration_id not in migration_ids:
                migration_ids.append(migration.migration_id)
        digest_material = json.dumps(
            {"cpu": cpu.cpu_id, "epoch": cpu.epoch, "requests": sorted(request_ids),
             "migrations": sorted(migration_ids)}, sort_keys=True).encode()
        digest = "sha256:" + hashlib.sha256(digest_material).hexdigest()[:24]
        snapshot = RecoverySnapshot(
            snapshot_id=self._next_id("snap"),
            cpu_id=cpu.cpu_id,
            worker_id=cpu.worker_id,
            at_ms=at_ms,
            kind=kind,
            request_ids=request_ids,
            migration_ids=migration_ids,
            queue_digest=digest,
            checksum=digest,
            size_bytes=estimate_bytes({"requests": request_ids, "migrations": migration_ids}),
        )
        self.snapshots.append_evict_oldest(snapshot)
        self._decision(at_ms, Code.SNAPSHOT_CREATED, snapshot.snapshot_id, True,
                       Code.SNAPSHOT_CREATED, cpuId=cpu.cpu_id,
                       snapshotKind=kind, requestCount=len(request_ids), checksum=digest)
        return snapshot

    def _create_migration_record(
        self, request: RequestRecord, cpu: CpuRecord, slot: Optional[SlotRecord],
        lease: Optional[SlotLease], at_ms: int, reason: str,
        snapshot_id: Optional[str],
    ) -> MigrationRecord:
        request.migration_seq += 1
        record = MigrationRecord(
            migration_id=self._next_id("migration"),
            request_id=request.request_id,
            tenant_id=request.tenant_id,
            from_cpu_id=cpu.cpu_id,
            from_cpu_epoch=cpu.epoch,
            from_worker_id=cpu.worker_id,
            from_worker_generation=cpu.worker_generation,
            from_slot_id=slot.slot_id if slot else None,
            from_slot_generation=(lease.slot_generation if lease else None),
            from_lease_id=lease.lease_id if lease else None,
            created_at_ms=at_ms,
            updated_at_ms=at_ms,
            migration_seq=request.migration_seq,
            state=MigrationState.PENDING.value,
            snapshot_id=snapshot_id,
            reason=reason,
        )
        try:
            self.migrations.put(record.migration_id, record)
        except CapacityExceeded as exc:
            self._violation("MIGRATION_RECORD_CAPACITY", str(exc), request.request_id, at_ms)
        return record

    def _enqueue_migration_entry(self, request: RequestRecord, at_ms: int,
                                  source: str, sequence: int,
                                  available_at_ms: int = 0) -> Tuple[bool, str]:
        entry = QueueEntry(
            entry_id=self._next_id("mig-entry"),
            request_id=request.request_id,
            tenant_id=request.tenant_id,
            task_name=request.task_name,
            enqueued_at_ms=at_ms,
            source=source,
            migration_seq=sequence,
            available_at_ms=available_at_ms,
            weight=self.tenants.get(request.tenant_id).weight
            if request.tenant_id in self.tenants else 1.0,
        )
        accepted, reason = self.migration.add(entry)
        if accepted:
            request.phase = RequestPhase.QUEUED_MIGRATION.value
            request.add_event(at_ms, Code.MIGRATION_ENQUEUED, source)
        return accepted, reason

    def _migrate_cpu_queue_entries(self, cpu: CpuRecord, at_ms: int, reason: str,
                                    snapshot_id: Optional[str]) -> int:
        queue = self.cpu_queues.get(cpu.cpu_id)
        if queue is None:
            return 0
        entries = list(queue)
        queue.clear()
        moved = 0
        for entry in entries:
            request = self.requests.get(entry.request_id)
            if request is None or request.is_terminal:
                continue
            record = self._create_migration_record(
                request, cpu, None, None, at_ms, reason, snapshot_id)
            accepted, why = self._enqueue_migration_entry(
                request, at_ms, reason, record.migration_seq)
            if accepted:
                record.state = MigrationState.ENQUEUED.value
                moved += 1
            else:
                record.state = MigrationState.FAILED.value
                record.updated_at_ms = at_ms
                tenant = self.tenants.get(request.tenant_id)
                if tenant is not None:
                    tenant.last_reject_code = why
                self._decision(at_ms, "MIGRATE_CPU_QUEUE", request.request_id, False,
                              Code.MIGRATION_QUEUE_FULL, why, tenantId=request.tenant_id)
        return moved

    def _fence_active_cpu_leases(self, cpu: CpuRecord, at_ms: int, reason: str,
                                  snapshot_id: Optional[str]) -> int:
        fenced = 0
        for slot in list(self.slots.values()):
            lease = slot.lease
            if lease is None or lease.cpu_id != cpu.cpu_id:
                continue
            if slot.state != SlotState.LEASED.value:
                continue
            slot.fence()
            attempt = self.attempts.get(lease.attempt_id)
            if attempt is not None and attempt.state == AttemptState.RUNNING.value:
                attempt.state = AttemptState.FENCED.value
            request = self.requests.get(lease.request_id)
            if request is None:
                continue
            record = self._create_migration_record(
                request, cpu, slot, lease, at_ms, reason, snapshot_id)
            accepted, _ = self._enqueue_migration_entry(
                request, at_ms, reason, record.migration_seq)
            if accepted:
                record.state = MigrationState.ENQUEUED.value
                request.phase = RequestPhase.MIGRATING.value
                request.migration_attempts += 1
                fenced += 1
            else:
                record.state = MigrationState.FAILED.value
        return fenced

    @synchronized
    def remove_cpu(self, cpu_id: str, at_ms: Optional[int] = None,
                   reason: str = "cpu_scale_down") -> Decision:
        at = self._time(at_ms)
        cpu = self.cpus.get(cpu_id)
        if cpu is None:
            return self._decision(at, "REMOVE_CPU", cpu_id, False, "CPU_NOT_FOUND")
        if not cpu.online:
            return self._decision(at, "REMOVE_CPU", cpu_id, True, "CPU_ALREADY_OFFLINE")
        snapshot = self._snapshot_for_cpu(cpu, at, "PRE_MIGRATION")
        cpu.online = False
        cpu.epoch += 1
        worker = self.workers.get(cpu.worker_id) if cpu.worker_id else None
        if worker is not None:
            worker.state = "CPU_OFFLINE"
        queued_moved = self._migrate_cpu_queue_entries(cpu, at, reason, snapshot.snapshot_id)
        active_fenced = self._fence_active_cpu_leases(cpu, at, reason, snapshot.snapshot_id)
        return self._decision(
            at, "REMOVE_CPU", cpu_id, True, Code.CPU_OFFLINE,
            "CPU epoch advanced; old fences cannot touch new generation",
            snapshotId=snapshot.snapshot_id, queuedMoved=queued_moved,
            activeFenced=active_fenced, newCpuEpoch=cpu.epoch)

    @synchronized
    def crash_worker(self, worker_id: Optional[str] = None, cpu_id: Optional[str] = None,
                     at_ms: Optional[int] = None) -> Decision:
        at = self._time(at_ms)
        worker = None
        if worker_id is not None:
            worker = self.workers.get(worker_id)
        if worker is None and cpu_id is not None:
            for candidate in self.workers.values():
                if candidate.cpu_id == cpu_id and candidate.state == "ACTIVE":
                    worker = candidate
                    break
        if worker is None:
            return self._decision(at, "CRASH_WORKER", worker_id or cpu_id or "worker",
                                  False, "WORKER_NOT_FOUND")
        worker.state = "CRASHED"
        worker.crashed_at_ms = at
        cpu = self.cpus.get(worker.cpu_id)
        snapshot = self._snapshot_for_cpu(cpu, at, "CRASH_RECOVERY") if cpu else None
        fenced = 0
        if cpu is not None:
            fenced = self._fence_active_cpu_leases(cpu, at, "worker_crash",
                                                    snapshot.snapshot_id if snapshot else None)
        return self._decision(at, "CRASH_WORKER", worker.worker_id, True,
                              Code.WORKER_CRASHED, snapshotId=snapshot.snapshot_id if snapshot else None,
                              cpuId=worker.cpu_id, fencedLeases=fenced,
                              workerGeneration=worker.generation)

    @synchronized
    def migrate_request(self, request_id: str, at_ms: Optional[int] = None,
                        reason: str = "continuous_migration",
                        available_at_ms: int = 0) -> Decision:
        at = self._time(at_ms)
        request = self.requests.get(request_id)
        if request is None:
            return self._decision(at, "MIGRATE_REQUEST", request_id, False, "REQUEST_NOT_FOUND")
        if request.is_terminal:
            return self._decision(at, "MIGRATE_REQUEST", request_id, True,
                                  "MIGRATION_SKIPPED_TERMINAL",
                                  terminalOutcome=request.terminal_outcome)
        self.migration.remove_request(request_id)
        self.admission.remove_request(request_id)
        self._remove_cpu_queue_entries(request_id)
        cpu: Optional[CpuRecord] = None
        slot: Optional[SlotRecord] = None
        lease: Optional[SlotLease] = None
        for candidate in self.slots.values():
            current = candidate.lease
            if current is not None and current.request_id == request_id:
                slot = candidate
                lease = current
                cpu = self.cpus.get(current.cpu_id)
                if candidate.state == SlotState.LEASED.value:
                    candidate.fence()
                    attempt = self.attempts.get(current.attempt_id)
                    if attempt is not None and attempt.state == AttemptState.RUNNING.value:
                        attempt.state = AttemptState.FENCED
                break
        if cpu is None:
            online = [item for item in self.cpus.values() if item.online]
            cpu = sorted(online, key=lambda item: item.cpu_id)[0] if online else None
        if cpu is None:
            return self._decision(at, "MIGRATE_REQUEST", request_id, False,
                                  "NO_ONLINE_CPU_FOR_MIGRATION")
        record = self._create_migration_record(
            request, cpu, slot, lease, at, reason, None)
        request.restart_count += 1
        request.migration_attempts += 1
        accepted, why = self._enqueue_migration_entry(
            request, at, reason, record.migration_seq, available_at_ms)
        if not accepted:
            record.state = MigrationState.FAILED.value
            tenant = self.tenants.get(request.tenant_id)
            if tenant is not None:
                tenant.last_reject_code = why
            code = (Code.MIGRATION_TENANT_QUOTA_EXCEEDED
                    if why == "TENANT_QUOTA_EXCEEDED" else Code.MIGRATION_QUEUE_FULL)
            return self._decision(at, "MIGRATE_REQUEST", request_id, False, code, why,
                                  migrationSeq=request.migration_seq,
                                  restartCount=request.restart_count)
        record.state = MigrationState.ENQUEUED.value
        guard = request.restart_count >= self.limits.max_migration_restarts
        code = Code.MIGRATION_RESTART_GUARDED if guard else Code.MIGRATION_STARTED
        return self._decision(at, "MIGRATE_REQUEST", request_id, True, code,
                              migrationId=record.migration_id,
                              migrationSeq=request.migration_seq,
                              restartCount=request.restart_count,
                              guardTripped=guard, tenantId=request.tenant_id)

    @synchronized
    def submit_migration_retry(
        self, request_id: str, tenant_id: str, task_name: str = "retry-job",
        at_ms: Optional[int] = None, available_at_ms: int = 0,
    ) -> Decision:
        at = self._time(at_ms)
        if tenant_id not in self.tenants:
            self.register_tenant(tenant_id, at_ms=at)
        tenant = self.tenants[tenant_id]
        request = self.requests.get(request_id)
        created = False
        if request is None:
            request = RequestRecord(
                request_id=request_id, tenant_id=tenant_id, task_name=task_name,
                effect_key=f"effect:{request_id}:write_external_state",
                admitted_at_ms=at, phase=RequestPhase.QUEUED_MIGRATION.value)
            try:
                self.requests.put(request_id, request)
            except CapacityExceeded as exc:
                return self._decision(at, "MIGRATION_RETRY", request_id, False,
                                      Code.CAPACITY_EXCEEDED, str(exc))
            tenant.admitted += 1
            created = True
        tenant.retry_count += 1
        entry = QueueEntry(
            entry_id=self._next_id("retry-entry"), request_id=request_id,
            tenant_id=tenant_id, task_name=task_name, enqueued_at_ms=at,
            source="tenant_retry", migration_seq=request.migration_seq + 1,
            available_at_ms=available_at_ms, weight=tenant.weight)
        accepted, reason = self.migration.add(entry)
        if not accepted:
            if created:
                self.requests.pop(request_id)
                tenant.admitted -= 1
            tenant.last_reject_code = reason
            code = (Code.MIGRATION_TENANT_QUOTA_EXCEEDED
                    if reason == "TENANT_QUOTA_EXCEEDED" else Code.MIGRATION_QUEUE_FULL)
            return self._decision(at, "MIGRATION_RETRY", request_id, False, code, reason,
                                  tenantId=tenant_id)
        request.phase = RequestPhase.QUEUED_MIGRATION.value
        request.add_event(at, "TENANT_RETRY_ENQUEUED", reason)
        return self._decision(at, "MIGRATION_RETRY", request_id, True,
                              Code.MIGRATION_ENQUEUED, tenantId=tenant_id,
                              retryCount=tenant.retry_count, created=created)

    # ------------------------------------------------------------------
    # Recovery reconciliation and terminal convergence
    # ------------------------------------------------------------------

    @synchronized
    def reconcile_effect_only(self, request_id: str,
                               at_ms: Optional[int] = None) -> Optional[Decision]:
        at = self._time(at_ms)
        request = self.requests.get(request_id)
        if request is None or request.is_terminal:
            return None
        effect = self.effects.get(request.effect_key)
        if effect is None:
            return None
        if not request.external_effect_committed:
            request.external_effect_committed = True
            request.external_effect_id = effect.effect_id
        attempt_id = request.current_attempt_id
        attempt = self.attempts.get(attempt_id) if attempt_id else None
        if attempt is not None:
            event = self.create_completion(
                attempt.attempt_id, "SUCCEEDED", at,
                code="RECOVERY_EFFECT_LEDGER_CONFIRMED", source_queue="recovery_ledger")
            decision = self.deliver_completion(event, at)
        else:
            self._terminate_request(request, RequestPhase.SUCCEEDED, at,
                                    Code.RECONCILED_EFFECT, effect.effect_id)
            tenant = self.tenants.get(request.tenant_id)
            if tenant is not None:
                tenant.succeeded += 1
            decision = self._decision(at, "RECOVERY_RECONCILE", request_id, True,
                                      Code.RECONCILED_EFFECT, effect.effect_id)
        self._reclaim_request_slots(request_id, at)
        self.admission.remove_request(request_id)
        self.migration.remove_request(request_id)
        self._remove_cpu_queue_entries(request_id)
        return decision

    @synchronized
    def resolve_unknown(self, request_id: str, at_ms: Optional[int] = None,
                        query_result: str = "UNAVAILABLE") -> Decision:
        at = self._time(at_ms)
        request = self.requests.get(request_id)
        if request is None:
            return self._decision(at, "RESOLVE_UNKNOWN", request_id, False, "REQUEST_NOT_FOUND")
        if request.is_terminal:
            return self._decision(at, "RESOLVE_UNKNOWN", request_id, True,
                                  Code.COMPLETION_DUPLICATE,
                                  terminalOutcome=request.terminal_outcome)
        if query_result == "FOUND":
            decision = self.reconcile_effect_only(request_id, at)
            if decision is not None:
                return decision
        if query_result == "MISSING":
            return self._decision(at, "RESOLVE_UNKNOWN", request_id, False,
                                  "UNKNOWN_EFFECT_MISSING_RETRY_REQUIRED")
        self._terminate_request(
            request, RequestPhase.IN_DOUBT, at, Code.IN_DOUBT_REMAINS,
            "external execution outcome could not be established within recovery budget")
        tenant = self.tenants.get(request.tenant_id)
        if tenant is not None:
            tenant.in_doubt += 1
        self._reclaim_request_slots(request_id, at)
        return self._decision(at, "RESOLVE_UNKNOWN", request_id, True,
                              Code.IN_DOUBT_REMAINS,
                              "marked IN_DOUBT; not reported as success or ordinary failure")

    @synchronized
    def recover_worker(
        self, cpu_id: Optional[str] = None, worker_id: Optional[str] = None,
        at_ms: Optional[int] = None, started_at_ms: Optional[int] = None,
    ) -> Decision:
        at = self._time(at_ms)
        wall_started = time.perf_counter()
        affected: List[str] = []
        for migration in self.migrations.values():
            if cpu_id is not None and migration.from_cpu_id != cpu_id:
                continue
            if worker_id is not None and migration.from_worker_id != worker_id:
                continue
            if migration.request_id not in affected:
                affected.append(migration.request_id)
        for slot in self.slots.values():
            lease = slot.lease
            if lease is None:
                continue
            if cpu_id is not None and lease.cpu_id != cpu_id:
                continue
            if worker_id is not None and lease.worker_id != worker_id:
                continue
            if lease.request_id not in affected:
                affected.append(lease.request_id)
        reconciled = 0
        for request_id in affected:
            decision = self.reconcile_effect_only(request_id, at)
            if decision is not None and decision.code == Code.RECONCILED_EFFECT:
                reconciled += 1
        wall_ms = (time.perf_counter() - wall_started) * 1000.0
        logical_ms = max(0, at - (started_at_ms if started_at_ms is not None else at))
        metric = {
            "atMs": at, "cpuId": cpu_id, "workerId": worker_id,
            "affected": len(affected), "reconciledEffects": reconciled,
            "wallElapsedMs": round(wall_ms, 4), "logicalElapsedMs": logical_ms,
            "deadlineMs": self.limits.recovery_deadline_ms,
            "withinDeadline": wall_ms <= self.limits.recovery_deadline_ms
            and logical_ms <= self.limits.recovery_deadline_ms,
        }
        self.recovery_metrics.append(metric)
        return self._decision(at, "RECOVER_WORKER", cpu_id or worker_id or "runtime", True,
                              Code.RECOVERY_CONVERGED, **metric)

    @synchronized
    def run_recovery_cycle(self, at_ms: Optional[int] = None) -> Decision:
        return self.recover_worker(at_ms=at_ms)

    @synchronized
    def reclaim_fenced_slots(self, at_ms: Optional[int] = None) -> int:
        at = self._time(at_ms)
        reclaimed = 0
        for slot in self.slots.values():
            if slot.state != SlotState.FENCED.value:
                continue
            lease = slot.lease
            request_id = lease.request_id if lease else ""
            lease_id = lease.lease_id if lease else None
            slot.reclaim()
            reclaimed += 1
            self.slot_release_log.append({
                "atMs": at,
                "slotId": slot.slot_id,
                "leaseId": lease_id,
                "requestId": request_id,
                "code": "SLOT_FENCE_RECLAIMED_FOR_NEW_GENERATION",
            })
        if reclaimed:
            self._decision(at, "RECLAIM_FENCED_SLOTS", "slot-registry", True,
                           "FENCED_SLOTS_RECLAIMED", count=reclaimed)
        return reclaimed

    @synchronized
    def settle(self, at_ms: Optional[int] = None, max_iterations: int = 120,
               auto_execute: bool = True) -> Dict[str, Any]:
        at = self._time(at_ms)
        decisions: List[Decision] = []
        for _ in range(max_iterations):
            self.reclaim_fenced_slots(at)
            decisions.extend(self.schedule_admissions(at))
            decisions.extend(self.schedule_migration(at))
            for cpu_id in list(self.cpu_queues.keys()):
                decisions.extend(self.dispatch_cpu(cpu_id, at))
            if auto_execute:
                for attempt in list(self.attempts.values()):
                    if attempt.state == AttemptState.RUNNING.value and attempt.external_calls == 0:
                        decisions.append(self.execute_attempt(attempt.attempt_id, at, "COMMITTED"))
                for attempt in list(self.attempts.values()):
                    if attempt.state == AttemptState.EFFECT_COMMITTED.value:
                        event = self.create_completion(attempt.attempt_id, "SUCCEEDED", at)
                        decisions.append(self.deliver_completion(event, at))
            decisions.extend(self.process_cancellations(at))
            nonterminal = [request for request in self.requests.values() if not request.is_terminal]
            if not nonterminal and len(self.admission) == 0 and len(self.migration) == 0:
                break
        for request in list(self.requests.values()):
            if not request.is_terminal and request.resolution == "UNKNOWN_EXECUTION":
                effect = self.effects.get(request.effect_key)
                if effect is not None:
                    self.reconcile_effect_only(request.request_id, at)
                else:
                    self.resolve_unknown(request.request_id, at, "UNAVAILABLE")
        terminal = sum(1 for request in self.requests.values() if request.is_terminal)
        return {
            "atMs": at,
            "iterations": max_iterations,
            "terminalRequests": terminal,
            "totalRequests": len(self.requests),
            "decisions": [decision.to_dict() for decision in decisions],
        }

    def snapshot_report(self) -> Dict[str, Any]:
        return {
            "limits": asdict(self.limits),
            "clockMs": self.clock_ms,
            "memory": self.memory_stats(),
            "counters": dict(self.counters),
            "terminalLatenciesMs": self.terminal_latencies_ms(),
            "recoveryMetrics": self.recovery_metrics,
            "slotReleases": self.slot_release_log,
            "violations": [violation.to_dict() for violation in self.violations],
            "decisions": [decision.to_dict() for decision in self.decisions],
        }
