"""Domain records and state enums for the restart-window runtime."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


class RequestPhase(str, Enum):
    ACCEPTED = "ACCEPTED"
    QUEUED_GLOBAL = "QUEUED_GLOBAL"
    QUEUED_CPU = "QUEUED_CPU"
    MIGRATING = "MIGRATING"
    QUEUED_MIGRATION = "QUEUED_MIGRATION"
    RUNNING = "RUNNING"
    EFFECT_COMMITTED = "EFFECT_COMMITTED"
    RECOVERING = "RECOVERING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    IN_DOUBT = "IN_DOUBT"
    CANCELLED = "CANCELLED"


TERMINAL_PHASES = {
    RequestPhase.SUCCEEDED,
    RequestPhase.FAILED,
    RequestPhase.IN_DOUBT,
    RequestPhase.CANCELLED,
}


class AttemptState(str, Enum):
    CREATED = "CREATED"
    RUNNING = "RUNNING"
    EFFECT_COMMITTED = "EFFECT_COMMITTED"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"
    FENCED = "FENCED"
    CANCELLED = "CANCELLED"
    DEDUPED = "DEDUPED"


class MigrationState(str, Enum):
    PENDING = "PENDING"
    ENQUEUED = "ENQUEUED"
    IN_FLIGHT = "IN_FLIGHT"
    COMMITTED = "COMMITTED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class SlotState(str, Enum):
    FREE = "FREE"
    LEASED = "LEASED"
    FENCED = "FENCED"


class CancellationState(str, Enum):
    QUEUED = "QUEUED"
    DELIVERED = "DELIVERED"
    APPLIED = "APPLIED"
    REJECTED_FENCE = "REJECTED_FENCE"
    DUPLICATE_TERMINAL = "DUPLICATE_TERMINAL"
    BLOCKED_EFFECT = "BLOCKED_COMMITTED_EFFECT"


def _now_dict(value: Any) -> Any:
    if hasattr(value, "to_dict"):
        return value.to_dict()
    if isinstance(value, Enum):
        return value.value
    return value


@dataclass
class TenantRecord:
    tenant_id: str
    weight: float = 1.0
    admitted: int = 0
    succeeded: int = 0
    failed: int = 0
    in_doubt: int = 0
    cancelled: int = 0
    schedule_count: int = 0
    retry_count: int = 0
    backoff_until_ms: int = 0
    circuit_open_until_ms: int = 0
    last_reject_code: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class CpuRecord:
    cpu_id: str
    online: bool = True
    epoch: int = 1
    worker_id: Optional[str] = None
    worker_generation: int = 1
    role: str = "worker"

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class WorkerRecord:
    worker_id: str
    cpu_id: str
    generation: int = 1
    state: str = "ACTIVE"
    started_at_ms: int = 0
    crashed_at_ms: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class SlotLease:
    lease_id: str
    slot_id: str
    slot_generation: int
    request_id: str
    tenant_id: str
    attempt_id: str
    attempt_seq: int
    cpu_id: str
    cpu_epoch: int
    worker_id: str
    worker_generation: int
    started_at_ms: int

    def fence_tuple(self) -> Dict[str, Any]:
        return {
            "leaseId": self.lease_id,
            "slotId": self.slot_id,
            "slotGeneration": self.slot_generation,
            "requestId": self.request_id,
            "tenantId": self.tenant_id,
            "attemptId": self.attempt_id,
            "attemptSeq": self.attempt_seq,
            "cpuId": self.cpu_id,
            "cpuEpoch": self.cpu_epoch,
            "workerId": self.worker_id,
            "workerGeneration": self.worker_generation,
        }

    def to_dict(self) -> Dict[str, Any]:
        return self.fence_tuple()


@dataclass
class SlotRecord:
    slot_id: str
    generation: int = 0
    state: str = SlotState.FREE.value
    lease: Optional[SlotLease] = None
    home_cpu_id: Optional[str] = None

    @property
    def estimated_bytes(self) -> int:
        return 256 + (len(self.lease.lease_id) if self.lease else 0)

    def allocate(self, lease: SlotLease) -> None:
        self.generation += 1
        lease.slot_generation = self.generation
        self.lease = lease
        self.state = SlotState.LEASED.value

    def fence(self) -> None:
        if self.state == SlotState.LEASED.value:
            self.state = SlotState.FENCED.value

    def reclaim(self) -> None:
        self.lease = None
        self.state = SlotState.FREE.value

    def matches_completion(self, event: "CompletionEvent") -> bool:
        if self.lease is None or self.state != SlotState.LEASED.value:
            return False
        lease = self.lease
        return (
            event.lease_id == lease.lease_id
            and event.slot_id == lease.slot_id
            and event.slot_generation == lease.slot_generation
            and event.request_id == lease.request_id
            and event.attempt_id == lease.attempt_id
            and event.cpu_id == lease.cpu_id
            and event.cpu_epoch == lease.cpu_epoch
            and event.worker_id == lease.worker_id
            and event.worker_generation == lease.worker_generation
        )

    def matches_cancellation(self, request_id: str, attempt_id: str,
                              lease_id: str, slot_generation: int,
                              cpu_epoch: int, worker_generation: int) -> bool:
        if self.lease is None:
            return False
        lease = self.lease
        return (
            lease.lease_id == lease_id
            and lease.request_id == request_id
            and lease.attempt_id == attempt_id
            and lease.slot_generation == slot_generation
            and lease.cpu_epoch == cpu_epoch
            and lease.worker_generation == worker_generation
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "slotId": self.slot_id,
            "generation": self.generation,
            "state": self.state,
            "lease": self.lease.to_dict() if self.lease else None,
            "homeCpuId": self.home_cpu_id,
        }


@dataclass
class RequestRecord:
    request_id: str
    tenant_id: str
    task_name: str
    effect_key: str
    operation: str = "write_external_state"
    payload_digest: str = "sha256:empty"
    admitted_at_ms: int = 0
    phase: str = RequestPhase.ACCEPTED.value
    terminal_outcome: Optional[str] = None
    terminal_at_ms: Optional[int] = None
    terminal_code: Optional[str] = None
    terminal_reason: Optional[str] = None
    current_attempt_id: Optional[str] = None
    attempt_seq: int = 0
    migration_seq: int = 0
    restart_count: int = 0
    migration_attempts: int = 0
    external_effect_committed: bool = False
    external_effect_id: Optional[str] = None
    cancellation_request_id: Optional[str] = None
    resolution: Optional[str] = None
    timeline: List[Dict[str, Any]] = field(default_factory=list)

    @property
    def is_terminal(self) -> bool:
        return self.phase in TERMINAL_PHASES

    @property
    def estimated_bytes(self) -> int:
        return 512 + sum(len(str(x)) for x in self.timeline[-8:])

    def add_event(self, at_ms: int, code: str, detail: Optional[str] = None) -> None:
        self.timeline.append({"at": int(at_ms), "code": code, "detail": detail or ""})
        if len(self.timeline) > 32:
            self.timeline = self.timeline[-32:]

    def terminal_latency_ms(self) -> Optional[int]:
        if self.terminal_at_ms is None:
            return None
        return max(0, int(self.terminal_at_ms) - int(self.admitted_at_ms))

    def to_dict(self) -> Dict[str, Any]:
        data = dict(self.__dict__)
        data["phase"] = self.phase
        return data


@dataclass
class AttemptRecord:
    attempt_id: str
    request_id: str
    tenant_id: str
    attempt_seq: int
    kind: str = "EXECUTION"
    cpu_id: Optional[str] = None
    cpu_epoch: Optional[int] = None
    worker_id: Optional[str] = None
    worker_generation: Optional[int] = None
    slot_id: Optional[str] = None
    slot_generation: Optional[int] = None
    lease_id: Optional[str] = None
    started_at_ms: int = 0
    ended_at_ms: Optional[int] = None
    state: str = AttemptState.CREATED.value
    result_code: Optional[str] = None
    external_effect_id: Optional[str] = None
    external_calls: int = 0

    @property
    def estimated_bytes(self) -> int:
        return 320

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class QueueEntry:
    entry_id: str
    request_id: str
    tenant_id: str
    task_name: str
    enqueued_at_ms: int
    source: str = "global_admission"
    migration_seq: int = 0
    available_at_ms: int = 0
    weight: float = 1.0

    @property
    def available_at(self) -> int:
        return self.available_at_ms

    @property
    def enqueued_at(self) -> int:
        return self.enqueued_at_ms

    @property
    def estimated_bytes(self) -> int:
        return 180 + len(self.entry_id) + len(self.request_id) + len(self.task_name)

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class MigrationRecord:
    migration_id: str
    request_id: str
    tenant_id: str
    from_cpu_id: str
    from_cpu_epoch: int
    from_worker_id: Optional[str]
    from_worker_generation: int
    from_slot_id: Optional[str]
    from_slot_generation: Optional[int]
    from_lease_id: Optional[str]
    created_at_ms: int
    updated_at_ms: int
    migration_seq: int
    state: str = MigrationState.PENDING.value
    snapshot_id: Optional[str] = None
    reason: str = "cpu_scale_down"
    attempts: int = 0

    @property
    def estimated_bytes(self) -> int:
        return 420

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class CompletionEvent:
    completion_id: str
    request_id: str
    tenant_id: str
    attempt_id: str
    attempt_seq: int
    result: str
    code: str
    at_ms: int
    cpu_id: str
    cpu_epoch: int
    worker_id: str
    worker_generation: int
    slot_id: str
    slot_generation: int
    lease_id: str
    effect_key: str
    external_effect_id: Optional[str] = None
    payload_digest: str = "sha256:empty"
    source_queue: str = "worker"

    @property
    def at(self) -> int:
        return self.at_ms

    @property
    def estimated_bytes(self) -> int:
        return 520

    def fence_tuple(self) -> Dict[str, Any]:
        return {
            "completionId": self.completion_id,
            "requestId": self.request_id,
            "attemptId": self.attempt_id,
            "leaseId": self.lease_id,
            "slotId": self.slot_id,
            "slotGeneration": self.slot_generation,
            "cpuId": self.cpu_id,
            "cpuEpoch": self.cpu_epoch,
            "workerId": self.worker_id,
            "workerGeneration": self.worker_generation,
        }

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class CancellationRequest:
    cancel_id: str
    target_request_id: str
    tenant_id: str
    task_name: str
    at_ms: int
    reason: str = "user_cancel"
    target_attempt_id: Optional[str] = None
    target_slot_id: Optional[str] = None
    target_lease_id: Optional[str] = None
    target_slot_generation: Optional[int] = None
    target_cpu_epoch: Optional[int] = None
    target_worker_generation: Optional[int] = None
    state: str = CancellationState.QUEUED.value
    delivered_at_ms: Optional[int] = None
    code: Optional[str] = None

    @property
    def at(self) -> int:
        return self.at_ms

    @property
    def estimated_bytes(self) -> int:
        return 360

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class RecoverySnapshot:
    snapshot_id: str
    cpu_id: str
    worker_id: Optional[str]
    at_ms: int
    kind: str
    request_ids: List[str] = field(default_factory=list)
    migration_ids: List[str] = field(default_factory=list)
    queue_digest: str = "sha256:empty"
    checksum: str = "sha256:empty"
    size_bytes: int = 0

    @property
    def at(self) -> int:
        return self.at_ms

    @property
    def estimated_bytes(self) -> int:
        return 220 + len(self.request_ids) * 24 + len(self.migration_ids) * 24

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class ExternalEffect:
    effect_key: str
    effect_id: str
    request_id: str
    tenant_id: str
    operation: str
    payload_digest: str
    committed_at_ms: int
    first_attempt_id: str
    application_count: int = 1

    @property
    def estimated_bytes(self) -> int:
        return 300 + len(self.effect_key) + len(self.effect_id)

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class Decision:
    at_ms: int
    kind: str
    subject_id: str
    accepted: bool
    code: str
    message: str = ""
    details: Dict[str, Any] = field(default_factory=dict)

    @property
    def at(self) -> int:
        return self.at_ms

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class Violation:
    code: str
    message: str
    subject_id: str = ""
    at_ms: Optional[int] = None
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)
