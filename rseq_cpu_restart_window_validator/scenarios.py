"""Deterministic canonical incident and bounded-capacity stress."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .coordinator import RuntimeCoordinator
from .errors import Code
from .legacy import NaiveRuntime
from .limits import ResourceLimits
from .models import (
    CancellationRequest,
    QueueEntry,
    RecoverySnapshot,
    RequestPhase,
)
from .oracle import check_invariants, check_memory_bounds
from .chaos import ChaosCampaignReport, run_chaos_campaign as _run_chaos_campaign


@dataclass
class ScenarioCheck:
    name: str
    passed: bool
    detail: str = ""
    metrics: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {"name": self.name, "passed": self.passed,
                "detail": self.detail, "metrics": self.metrics}


@dataclass
class CanonicalScenarioReport:
    passed: bool
    checks: List[ScenarioCheck]
    coordinator: RuntimeCoordinator
    naive: Dict[str, Any]
    metrics: Dict[str, Any]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "passed": self.passed,
            "checks": [check.to_dict() for check in self.checks],
            "naive": self.naive,
            "metrics": self.metrics,
            "violations": [v.to_dict() for v in self.coordinator.violations],
            "memory": self.coordinator.memory_stats(),
            "decisions": [d.to_dict() for d in self.coordinator.decisions],
        }


@dataclass
class CapacityStressReport:
    passed: bool
    checks: List[ScenarioCheck]
    stats: Dict[str, Any]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "passed": self.passed,
            "checks": [check.to_dict() for check in self.checks],
            "stats": self.stats,
        }


def canonical_limits() -> ResourceLimits:
    return ResourceLimits(
        migration_queue_max_items=160,
        migration_queue_max_bytes=2_097_152,
        migration_queue_per_tenant_items=24,
        migration_records_max_items=512,
        migration_records_max_bytes=2_097_152,
        requests_max_items=512,
        requests_max_bytes=4_194_304,
        attempts_max_items=1024,
        attempts_max_bytes=4_194_304,
        slots_max_items=32,
        slots_max_bytes=524_288,
        tenants_max_items=16,
        cpus_max_items=8,
        workers_max_items=16,
        effects_max_items=512,
        effects_max_bytes=2_097_152,
        cancellation_requests_max_items=256,
        cancellation_requests_max_bytes=1_048_576,
        audit_max_items=8192,
        audit_max_bytes=8_388_608,
    )


def _check(checks: List[ScenarioCheck], name: str, condition: bool,
           detail: str = "", **metrics: Any) -> bool:
    checks.append(ScenarioCheck(name=name, passed=bool(condition), detail=detail,
                                metrics=metrics))
    return bool(condition)


def _route_to_cpu(coord: RuntimeCoordinator, request_id: str, cpu_id: str,
                  at_ms: int) -> QueueEntry:
    coord.admission.remove_request(request_id)
    coord.migration.remove_request(request_id)
    coord._remove_cpu_queue_entries(request_id)
    request = coord.requests[request_id]
    entry = QueueEntry(
        entry_id=coord._next_id("direct-entry"),
        request_id=request_id,
        tenant_id=request.tenant_id,
        task_name=request.task_name,
        enqueued_at_ms=at_ms,
        source="canonical_direct_route",
    )
    queue = coord.cpu_queues[cpu_id]
    if not queue.offer(entry):
        raise RuntimeError(f"canonical route failed for {request_id} to {cpu_id}")
    request.phase = RequestPhase.QUEUED_CPU.value
    request.add_event(at_ms, "DIRECT_ROUTE_CPU", cpu_id)
    return entry


def _complete_current(coord: RuntimeCoordinator, request_id: str, at_ms: int,
                      result: str = "SUCCEEDED", code: Optional[str] = None):
    request = coord.requests[request_id]
    event = coord.create_completion(request.current_attempt_id, result, at_ms, code=code)
    return coord.deliver_completion(event, at_ms)


def run_canonical_scenario(limits: Optional[ResourceLimits] = None) -> CanonicalScenarioReport:
    limits = limits or canonical_limits()
    coord = RuntimeCoordinator(limits)
    checks: List[ScenarioCheck] = []

    for tenant_id, weight in [("tenant-a", 1.0), ("tenant-b", 1.0),
                            ("bad-tenant", 1.0), ("fair-tenant-c", 1.0)]:
        coord.register_tenant(tenant_id, weight=weight, at_ms=0)

    coord.add_cpu("cpu-old", at_ms=0, slot_ids=["slot-1", "slot-2", "slot-3"],
                  worker_id="worker-old")
    coord.add_cpu("cpu-survivor", at_ms=0, slot_ids=["slot-4"],
                  worker_id="worker-survivor")

    coord.admit("req-effect", "tenant-a", "billing-write", at_ms=10,
                effect_key="effect:req-effect:external-write")
    coord.admit("req-flap", "tenant-a", "migration-flap", at_ms=20)
    coord.admit("req-name-old", "tenant-a", "report-job", at_ms=30)
    coord.admit("req-normal-b", "tenant-b", "normal-order", at_ms=40)
    coord.admit("req-doubt-resolved", "tenant-b", "probe-unknown-resolved", at_ms=50)
    coord.admit("req-doubt-lost", "tenant-b", "probe-unknown-unresolved", at_ms=60)
    coord.admit("req-bad-seed", "bad-tenant", "flaky-retry", at_ms=70)

    _route_to_cpu(coord, "req-bad-seed", "cpu-survivor", 80)
    coord.dispatch_cpu("cpu-survivor", at_ms=90)
    coord.execute_attempt(coord.requests["req-bad-seed"].current_attempt_id, 95,
                          outcome="FAILED", fail_code="PERSISTENT_EXTERNAL_FAILURE")

    _route_to_cpu(coord, "req-effect", "cpu-old", 100)
    coord.dispatch_cpu("cpu-old", at_ms=100)
    _route_to_cpu(coord, "req-name-old", "cpu-old", 110)
    coord.dispatch_cpu("cpu-old", at_ms=110)
    _route_to_cpu(coord, "req-flap", "cpu-old", 120)
    coord.dispatch_cpu("cpu-old", at_ms=120)

    _route_to_cpu(coord, "req-normal-b", "cpu-survivor", 130)
    coord.dispatch_cpu("cpu-survivor", at_ms=130)
    normal_exec = coord.execute_attempt(
        coord.requests["req-normal-b"].current_attempt_id, 140, outcome="COMMITTED")
    normal_complete = _complete_current(coord, "req-normal-b", 145)

    effect_exec = coord.execute_attempt(
        coord.requests["req-effect"].current_attempt_id, 150, outcome="COMMITTED")
    old_effect_completion = coord.create_completion(
        coord.requests["req-effect"].current_attempt_id, "SUCCEEDED", 160,
        code="OLD_CPU_COMPLETION_RECORD", completion_id="comp-safe-effect-old")
    old_slot1_lease = coord.slots["slot-1"].lease
    old_slot1_fence = {
        "lease_id": old_slot1_lease.lease_id,
        "slot_generation": old_slot1_lease.slot_generation,
        "cpu_epoch": old_slot1_lease.cpu_epoch,
        "worker_generation": old_slot1_lease.worker_generation,
        "attempt_id": old_slot1_lease.attempt_id,
    }
    old_name_slot2_lease = coord.slots["slot-2"].lease
    old_name_fence = {
        "lease_id": old_name_slot2_lease.lease_id,
        "slot_generation": old_name_slot2_lease.slot_generation,
        "cpu_epoch": old_name_slot2_lease.cpu_epoch,
        "worker_generation": old_name_slot2_lease.worker_generation,
        "attempt_id": old_name_slot2_lease.attempt_id,
    }

    cpu_offline = coord.remove_cpu("cpu-old", at_ms=200, reason="cpu_scale_down")

    old_name_cancel = CancellationRequest(
        cancel_id="cancel-safe-name-old", target_request_id="req-name-old",
        tenant_id="tenant-a", task_name="report-job", at_ms=210,
        reason="scale-down-user-cancel",
        target_attempt_id=old_name_fence["attempt_id"], target_slot_id="slot-2",
        target_lease_id=old_name_fence["lease_id"],
        target_slot_generation=old_name_fence["slot_generation"],
        target_cpu_epoch=old_name_fence["cpu_epoch"],
        target_worker_generation=old_name_fence["worker_generation"])
    coord.enqueue_cancellation(old_name_cancel)
    old_name_cancel_decisions = coord.process_cancellations(at_ms=210)

    worker_crash = coord.crash_worker(worker_id="worker-old", cpu_id="cpu-old", at_ms=220)
    worker_replace = coord.replace_worker(
        "worker-survivor", "worker-recovery", "cpu-survivor", at_ms=250)
    recovery = coord.recover_worker(cpu_id="cpu-old", at_ms=300, started_at_ms=200)

    def restart_flap(at_ms: int):
        migration = coord.migrate_request("req-flap", at_ms, reason="continuous_cpu_migration")
        coord._reclaim_request_slots("req-flap", at_ms)
        coord.schedule_migration(at_ms + 10)
        coord.dispatch_cpu("cpu-survivor", at_ms + 20)
        return migration

    flap_migrations = [restart_flap(400), restart_flap(500), restart_flap(600)]
    flap_guard_decision = flap_migrations[-1]

    coord.add_cpu("cpu-replacement", at_ms=650, slot_ids=["slot-1"],
                  worker_id="worker-replacement-new")
    coord.slots["slot-1"].home_cpu_id = "cpu-replacement"

    coord.admit("req-name-new", "tenant-b", "report-job", at_ms=700)
    _route_to_cpu(coord, "req-name-new", "cpu-replacement", 705)
    coord.dispatch_cpu("cpu-replacement", at_ms=710)
    new_name_attempt = coord.requests["req-name-new"].current_attempt_id
    new_slot1_generation = coord.slots["slot-1"].generation

    stale_new_cancel = CancellationRequest(
        cancel_id="cancel-stale-old-cpu-fence", target_request_id="req-name-new",
        tenant_id="tenant-b", task_name="report-job", at_ms=840,
        reason="delayed-old-cpu-signal",
        target_attempt_id=old_slot1_fence["attempt_id"], target_slot_id="slot-1",
        target_lease_id=old_slot1_fence["lease_id"],
        target_slot_generation=old_slot1_fence["slot_generation"],
        target_cpu_epoch=old_slot1_fence["cpu_epoch"],
        target_worker_generation=old_slot1_fence["worker_generation"])
    stale_cancel_decision = coord.deliver_cancellation(stale_new_cancel, 840)

    late_old_name_cancel = CancellationRequest(
        cancel_id="cancel-late-old-name-duplicate", target_request_id="req-name-old",
        tenant_id="tenant-a", task_name="report-job", at_ms=850,
        reason="delayed-duplicate",
        target_attempt_id=old_name_fence["attempt_id"], target_slot_id="slot-2",
        target_lease_id=old_name_fence["lease_id"],
        target_slot_generation=old_name_fence["slot_generation"],
        target_cpu_epoch=old_name_fence["cpu_epoch"],
        target_worker_generation=old_name_fence["worker_generation"])
    late_old_cancel_decision = coord.deliver_cancellation(late_old_name_cancel, 850)

    late_completion_decision = coord.deliver_completion(old_effect_completion, 900)

    new_name_exec = coord.execute_attempt(new_name_attempt, 920, outcome="COMMITTED")
    new_name_complete = _complete_current(coord, "req-name-new", 930)

    flap_reconcile = coord.reconcile_effect_only("req-flap", 950)
    flap_execute = coord.execute_attempt(
        coord.requests["req-flap"].current_attempt_id, 960, outcome="COMMITTED")
    flap_complete = _complete_current(coord, "req-flap", 970)

    _route_to_cpu(coord, "req-doubt-resolved", "cpu-survivor", 1005)
    coord.dispatch_cpu("cpu-survivor", at_ms=1010)
    doubt_resolved_exec = coord.execute_attempt(
        coord.requests["req-doubt-resolved"].current_attempt_id, 1020,
        outcome="COMMITTED_RESPONSE_LOST")

    _route_to_cpu(coord, "req-doubt-lost", "cpu-replacement", 1055)
    coord.dispatch_cpu("cpu-replacement", at_ms=1060)
    doubt_lost_exec = coord.execute_attempt(
        coord.requests["req-doubt-lost"].current_attempt_id, 1070, outcome="UNKNOWN")

    doubt_resolved_resolution = coord.resolve_unknown(
        "req-doubt-resolved", 1100, query_result="FOUND")
    doubt_lost_resolution = coord.resolve_unknown(
        "req-doubt-lost", 1200, query_result="UNAVAILABLE")

    flood_decisions: List[Any] = []
    for index in range(100):
        flood_decisions.append(coord.submit_migration_retry(
            f"bad-flood-{index:03d}", "bad-tenant", "flaky-retry", at_ms=1300))
    fair_a_decision = coord.submit_migration_retry(
        "fair-a-order", "tenant-b", "normal-order", at_ms=1310)
    fair_c_decision = coord.submit_migration_retry(
        "fair-c-order", "fair-tenant-c", "normal-order", at_ms=1320)
    fair_schedule = coord.schedule_migration(at_ms=1400, max_tasks=3)
    settle_summary = coord.settle(at_ms=1600, max_iterations=160)

    violations = check_invariants(coord, require_terminal=True)
    memory_violations = check_memory_bounds(coord)
    naive = NaiveRuntime().run_canonical()

    requests = coord.requests
    req_effect = requests["req-effect"]
    req_name_new = requests["req-name-new"]
    req_name_old = requests["req-name-old"]
    req_flap = requests["req-flap"]
    req_doubt_resolved = requests["req-doubt-resolved"]
    req_doubt_lost = requests["req-doubt-lost"]
    req_normal_b = requests["req-normal-b"]

    quota_rejects = [d for d in flood_decisions
                     if d.code == Code.MIGRATION_TENANT_QUOTA_EXCEEDED]
    stale_slot_details = late_completion_decision.details
    fair_scheduled_ids = [d.subject_id for d in fair_schedule]
    max_latency = max(coord.terminal_latencies_ms().values())
    max_recovery_wall = max((m["wallElapsedMs"] for m in coord.recovery_metrics), default=0.0)
    max_recovery_logical = max((m["logicalElapsedMs"] for m in coord.recovery_metrics), default=0)
    stale_release_at_900 = [
        release for release in coord.slot_release_log
        if release.get("atMs") == 900 and release.get("slotId") == "slot-1"
        and release.get("code") == Code.SLOT_RELEASED
    ]
    new_name_release = next((r for r in coord.slot_release_log
                            if r.get("requestId") == "req-name-new"), None)

    _check(checks, "safe-invariants-clean", not violations,
           f"{len(violations)} invariant violations",
           violationCodes=[v.code for v in violations[:20]])
    _check(checks, "all-requests-one-explainable-terminal",
           all(request.is_terminal and request.terminal_outcome for request in requests.values()),
           f"{len(requests)} requests terminal",
           terminalCounts=_terminal_counts(coord))
    _check(checks, "confirmed-effect-not-duplicated-or-lost",
           req_effect.terminal_outcome == RequestPhase.SUCCEEDED.value
           and coord.effects.get("effect:req-effect:external-write") is not None
           and len([e for e in coord.effects.values()
                    if e.request_id == "req-effect"]) == 1
           and effect_exec.code == Code.EXTERNAL_EFFECT_COMMITTED,
           "one stable effect key and one effect record",
           effectApplicationCount=coord.effects["effect:req-effect:external-write"].application_count)
    _check(checks, "late-old-completion-fenced-from-reused-slot",
           late_completion_decision.code == Code.LATE_COMPLETION_STALE_SLOT
           and stale_slot_details.get("currentSlotRequestId") == "req-name-new"
           and stale_slot_details.get("eventSlotGeneration") == 1
           and stale_slot_details.get("currentSlotGeneration") == new_slot1_generation
           and not stale_release_at_900,
           "old completion ignored before new tenant slot release",
           details=stale_slot_details)
    _check(checks, "same-name-new-tenant-completes-on-current-generation",
           req_name_new.tenant_id == "tenant-b"
           and req_name_new.terminal_outcome == RequestPhase.SUCCEEDED.value
           and new_name_complete.code == Code.COMPLETION_ACCEPTED
           and new_name_release is not None
           and new_name_release.get("requestId") == "req-name-new"
           and new_name_release.get("slotId") == "slot-1"
           and new_name_release.get("completionId") == new_name_complete.subject_id,
           "tenant-b same-name request succeeds and releases its own lease",
           release=new_name_release)
    _check(checks, "stale-cancellation-fence-rejected",
           stale_cancel_decision.code == Code.CANCELLATION_FENCE_STALE
           and req_name_new.phase == RequestPhase.SUCCEEDED.value,
           "old generation cancellation cannot terminate new task",
           code=stale_cancel_decision.code)
    _check(checks, "old-same-name-request-cancelled-once",
           req_name_old.tenant_id == "tenant-a"
           and req_name_old.terminal_outcome == RequestPhase.CANCELLED.value
           and old_name_cancel_decisions[-1].code == Code.CANCELLATION_APPLIED
           and late_old_cancel_decision.code == Code.CANCELLATION_ALREADY_TERMINAL,
           "authoritative cancel applies; delayed duplicate is idempotent")
    _check(checks, "continuous-migration-guard-converges-flap",
           req_flap.terminal_outcome == RequestPhase.SUCCEEDED.value
           and req_flap.restart_count == limits.max_migration_restarts
           and flap_guard_decision.code == Code.MIGRATION_RESTART_GUARDED
           and req_flap.terminal_latency_ms() <= limits.terminal_deadline_ms,
           "restart guard reconciles and executes once idempotently",
           restartCount=req_flap.restart_count,
           latencyMs=req_flap.terminal_latency_ms())
    _check(checks, "unknown-outcomes-explicitly-marked-and-reconciled",
           doubt_resolved_exec.code == Code.EXTERNAL_OUTCOME_UNKNOWN
           and doubt_lost_exec.code == Code.EXTERNAL_OUTCOME_UNKNOWN
           and req_doubt_resolved.terminal_outcome == RequestPhase.SUCCEEDED.value
           and req_doubt_lost.terminal_outcome == RequestPhase.IN_DOUBT.value
           and req_doubt_lost.terminal_code == Code.IN_DOUBT_REMAINS,
           "committed-but-lost response reconciles; unresolvable stays IN_DOUBT",
           resolved=doubt_resolved_resolution.code,
           unresolved=doubt_lost_resolution.code)
    _check(checks, "faulty-tenant-cannot-fill-migration-queue",
           len(quota_rejects) == 76
           and coord.migration.tenant_lengths().get("bad-tenant", 0) <= limits.migration_queue_per_tenant_items
           and coord.migration.stats()["items"] <= limits.migration_queue_max_items,
           "per-tenant quota and global cap reject retry flood",
           acceptedBad=coord.migration.tenant_lengths().get("bad-tenant", 0),
           quotaRejects=len(quota_rejects))
    _check(checks, "unaffected-tenants-scheduled-before-second-bad-retry",
           "fair-c-order" in fair_scheduled_ids and "fair-a-order" in fair_scheduled_ids
           and fair_scheduled_ids[0] == "bad-flood-000",
           "weighted least-service selection interleaves tenants",
           scheduleOrder=fair_scheduled_ids)
    _check(checks, "recovery-within-2-seconds",
           max_recovery_wall <= limits.recovery_deadline_ms
           and max_recovery_logical <= limits.recovery_deadline_ms
           and recovery.details.get("withinDeadline") is True,
           "recovery sweep meets wall and logical deadline",
           maxWallMs=max_recovery_wall, maxLogicalMs=max_recovery_logical)
    _check(checks, "associated-requests-terminal-within-5-seconds",
           max_latency <= limits.terminal_deadline_ms,
           "all canonical terminal latencies satisfy deadline",
           maxLatencyMs=max_latency, deadlineMs=limits.terminal_deadline_ms)
    _check(checks, "all-memory-surfaces-within-real-caps",
           not memory_violations,
           f"{len(memory_violations)} memory bound violations",
           stats=coord.memory_stats())
    _check(checks, "naive-negative-model-reproduces-all-incidents",
           naive["passed"],
           f"{len(naive['codes'])} incident codes; external effects={naive['externalEffectCount']}",
           codes=naive["codes"])
    _check(checks, "normal-tenant-baseline-task-completes",
           req_normal_b.terminal_outcome == RequestPhase.SUCCEEDED.value
           and normal_exec.code == Code.EXTERNAL_EFFECT_COMMITTED
           and normal_complete.code == Code.COMPLETION_ACCEPTED,
           "unaffected tenant path remains correct")

    passed = all(check.passed for check in checks)
    metrics = {
        "terminalCounts": _terminal_counts(coord),
        "maxTerminalLatencyMs": max_latency,
        "maxRecoveryWallMs": round(max_recovery_wall, 4),
        "maxRecoveryLogicalMs": max_recovery_logical,
        "floodQuotaRejects": len(quota_rejects),
        "fairScheduleOrder": fair_scheduled_ids,
        "decisionCount": len(coord.decisions),
        "violationCount": len(violations),
        "settle": {key: value for key, value in settle_summary.items() if key != "decisions"},
    }
    return CanonicalScenarioReport(passed=passed, checks=checks, coordinator=coord,
                                   naive=naive, metrics=metrics)


def _terminal_counts(coord: RuntimeCoordinator) -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for request in coord.requests.values():
        if request.terminal_outcome:
            counts[request.terminal_outcome] = counts.get(request.terminal_outcome, 0) + 1
    return counts


def run_capacity_stress() -> CapacityStressReport:
    limits = ResourceLimits.tiny()
    coord = RuntimeCoordinator(limits)
    checks: List[ScenarioCheck] = []

    for tenant_id in ["tenant-a", "tenant-b", "tenant-c", "tenant-d"]:
        coord.register_tenant(tenant_id, at_ms=0)
    coord.add_cpu("cpu-a", at_ms=0, slot_ids=["s1", "s2"], worker_id="worker-a")
    coord.add_cpu("cpu-b", at_ms=0, slot_ids=["s3", "s4"], worker_id="worker-b")

    admission_decisions = []
    for index in range(6):
        admission_decisions.append(coord.admit(
            f"cap-admit-{index}", "tenant-a", "cap-job", at_ms=1 + index))
    admission_accepted = [d for d in admission_decisions if d.accepted]
    _check(checks, "admission-queue-count-cap",
           len(coord.admission) <= limits.admission_queue_max_items
           and len(admission_accepted) == limits.admission_queue_max_items
           and any(not d.accepted for d in admission_decisions),
           "global admission rejects at tiny cap",
           queueLength=len(coord.admission), accepted=len(admission_accepted))

    routed = coord.schedule_admissions(at_ms=10, cpu_id="cpu-a")
    cpu_queue = coord.cpu_queues["cpu-a"]
    dummy_rejected = 0
    for index in range(10):
        dummy = QueueEntry(
            entry_id=f"dummy-cpu-{index}", request_id=f"dummy-cpu-request-{index}",
            tenant_id="tenant-a", task_name="dummy", enqueued_at_ms=11)
        if not cpu_queue.offer(dummy):
            dummy_rejected += 1
    _check(checks, "per-cpu-queue-real-cap",
           len(cpu_queue) <= limits.cpu_queue_max_items_per_cpu
           and cpu_queue.total_bytes <= limits.cpu_queue_max_bytes_per_cpu
           and dummy_rejected > 0 and cpu_queue.rejected > 0,
           "each CPU queue enforces items and bytes",
           stats=cpu_queue.stats(), dummyRejected=dummy_rejected)

    migration_decisions = []
    for index in range(6):
        migration_decisions.append(coord.submit_migration_retry(
            f"cap-mig-{index}", "tenant-b", "mig-retry", at_ms=20 + index))
    _check(checks, "migration-queue-global-and-tenant-caps",
           len(coord.migration) <= limits.migration_queue_max_items
           and coord.migration.tenant_lengths().get("tenant-b", 0)
           <= limits.migration_queue_per_tenant_items
           and sum(1 for d in migration_decisions if not d.accepted) >= 3
           and coord.migration.total_bytes <= limits.migration_queue_max_bytes,
           "migration backup has global and per-tenant caps",
           stats=coord.migration.stats())

    coord.remove_cpu("cpu-a", at_ms=30, reason="capacity-scale-down")
    _check(checks, "migration-record-cap",
           len(coord.migrations) <= limits.migration_records_max_items
           and coord.migrations.total_bytes <= limits.migration_records_max_bytes,
           "migration records are bounded", stats=coord.migrations.stats())

    for index in range(12):
        event = RecoverySnapshot(
            snapshot_id=f"cap-snap-{index}", cpu_id="cpu-b", worker_id="worker-b",
            at_ms=40 + index, kind="CAPACITY")
        coord.snapshots.append_evict_oldest(event)
    _check(checks, "recovery-snapshot-ring-cap",
           len(coord.snapshots) <= limits.recovery_snapshots_max_items
           and coord.snapshots.evicted_items > 0
           and coord.snapshots.total_bytes <= limits.recovery_snapshots_max_bytes,
           "snapshot log evicts oldest and stays bounded",
           stats=coord.snapshots.stats())

    from .models import CompletionEvent
    for index in range(12):
        event = CompletionEvent(
            completion_id=f"cap-comp-{index}", request_id=f"cap-comp-request-{index}",
            tenant_id="tenant-c", attempt_id=f"cap-att-{index}", attempt_seq=1,
            result="SUCCEEDED", code="CAP", at_ms=50 + index, cpu_id="cpu-b",
            cpu_epoch=1, worker_id="worker-b", worker_generation=1, slot_id="s3",
            slot_generation=1, lease_id=f"cap-lease-{index}",
            effect_key=f"effect:cap-comp-request-{index}")
        coord.completions.append_evict_oldest(event)
    _check(checks, "completion-event-ring-cap",
           len(coord.completions) <= limits.completion_events_max_items
           and coord.completions.evicted_items > 0
           and coord.completions.total_bytes <= limits.completion_events_max_bytes,
           "completion event log is a bounded ring",
           stats=coord.completions.stats())

    for index in range(8):
        cancel = CancellationRequest(
            cancel_id=f"cap-cancel-{index}", target_request_id=f"cap-cancel-request-{index}",
            tenant_id="tenant-d", task_name="cap-cancel", at_ms=60 + index)
        coord.enqueue_cancellation(cancel)
    _check(checks, "cancellation-request-queue-cap",
           len(coord.cancellations) <= limits.cancellation_requests_max_items
           and coord.cancellations.rejected > 0
           and coord.cancellations.total_bytes <= limits.cancellation_requests_max_bytes,
           "cancellation queue applies hard backpressure",
           stats=coord.cancellations.stats())

    memory_violations = check_memory_bounds(coord)
    _check(checks, "all-capacity-containers-within-budgets",
           not memory_violations, f"{len(memory_violations)} violations",
           violationCodes=[v.code for v in memory_violations])

    passed = all(check.passed for check in checks)
    return CapacityStressReport(passed=passed, checks=checks, stats=coord.memory_stats())


# Re-exported for package-level convenience and the initial package API.
run_chaos_campaign = _run_chaos_campaign
__all__ = ["CanonicalScenarioReport", "CapacityStressReport", "ChaosCampaignReport",
           "run_canonical_scenario", "run_capacity_stress", "run_chaos_campaign"]
