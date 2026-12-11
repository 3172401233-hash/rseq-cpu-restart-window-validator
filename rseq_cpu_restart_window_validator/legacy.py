"""Deliberately unsafe baseline used as a negative oracle.

This model is not a production implementation.  It reproduces the exact
failure chain from the task: identity by reusable task name/slot, snapshot
replay without idempotency, unconditional late-completion slot release,
unbounded FIFO migration queue and optimistic handling of unknown outcomes.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from .errors import NaiveCode


class NaiveRuntime:
    def __init__(self) -> None:
        self.tasks: Dict[str, Dict[str, Any]] = {}
        self.name_index: Dict[str, str] = {}
        self.tenants: Dict[str, Dict[str, int]] = {}
        self.slots: Dict[str, Dict[str, Any]] = {
            "slot-1": {"slotId": "slot-1", "currentRequestId": None, "currentTenantId": None},
            "slot-2": {"slotId": "slot-2", "currentRequestId": None, "currentTenantId": None},
        }
        self.external_effects: List[Dict[str, Any]] = []
        self.old_cpu_completion_queue: List[Dict[str, Any]] = []
        self.migration_queue: List[Dict[str, Any]] = []
        self.incidents: List[Dict[str, Any]] = []
        self.slot_release_events: List[Dict[str, Any]] = []
        self.cancelled_by_name: List[Dict[str, Any]] = []
        self.scheduled: List[str] = []

    def _incident(self, code: str, message: str, **details: Any) -> Dict[str, Any]:
        incident = {"code": code, "message": message, "details": details}
        self.incidents.append(incident)
        return incident

    def register_tenant(self, tenant_id: str) -> None:
        self.tenants.setdefault(tenant_id, {"admitted": 0, "scheduled": 0})

    def admit(self, request_id: str, tenant_id: str, task_name: str,
               at_ms: int = 0) -> Dict[str, Any]:
        self.register_tenant(tenant_id)
        task = {
            "requestId": request_id,
            "tenantId": tenant_id,
            "taskName": task_name,
            "atMs": at_ms,
            "status": "QUEUED",
            "attempts": 0,
            "terminal": None,
        }
        self.tasks[request_id] = task
        # The legacy runtime resolves cancellation/signals by mutable name.
        self.name_index[task_name] = request_id
        self.tenants[tenant_id]["admitted"] += 1
        return task

    def dispatch(self, request_id: str, slot_id: str, at_ms: int = 0) -> None:
        task = self.tasks[request_id]
        task["status"] = "RUNNING"
        task["slotId"] = slot_id
        task["attempts"] += 1
        slot = self.slots[slot_id]
        slot["currentRequestId"] = request_id
        slot["currentTenantId"] = task["tenantId"]
        self.scheduled.append(request_id)
        self.tenants[task["tenantId"]]["scheduled"] += 1

    def execute_external(self, request_id: str, at_ms: int = 0,
                         outcome: str = "COMMITTED") -> Dict[str, Any]:
        task = self.tasks[request_id]
        if outcome == "UNKNOWN":
            # Legacy code treats a lost response as ordinary success.
            task["status"] = "SUCCEEDED"
            task["terminal"] = "SUCCEEDED"
            self._incident(
                NaiveCode.UNKNOWN_TREATED_SUCCESS,
                "unknown execution outcome was reported as success",
                requestId=request_id, atMs=at_ms)
            return {"outcome": "UNKNOWN", "terminal": "SUCCEEDED"}
        effect = {
            "effectId": f"naive-effect-{len(self.external_effects) + 1}",
            "requestId": request_id,
            "tenantId": task["tenantId"],
            "taskName": task["taskName"],
            "atMs": at_ms,
            "attempt": task["attempts"],
            # No stable idempotency key: every replay appends another effect.
        }
        self.external_effects.append(effect)
        task["status"] = "EFFECT_WRITTEN"
        return effect

    def queue_completion_on_old_cpu(self, completion: Dict[str, Any]) -> None:
        self.old_cpu_completion_queue.append(completion)
        self._incident(
            NaiveCode.COMPLETION_STUCK_OLD_QUEUE,
            "completion record remains in the dead CPU queue",
            completionId=completion.get("completionId"),
            requestId=completion.get("requestId"),
            oldQueueLength=len(self.old_cpu_completion_queue))

    def crash_recovery_replay(self, request_id: str, at_ms: int = 300) -> None:
        task = self.tasks[request_id]
        # Recovery loads a pre-migration snapshot and blindly reruns the task.
        self.dispatch(request_id, task.get("slotId", "slot-1"), at_ms)
        self.execute_external(request_id, at_ms)
        task["status"] = "SUCCEEDED"
        task["terminal"] = "SUCCEEDED"
        if len([e for e in self.external_effects if e["requestId"] == request_id]) > 1:
            self._incident(
                NaiveCode.DUPLICATE_EXTERNAL_EFFECT,
                "snapshot replay created a second external effect",
                requestId=request_id,
                externalEffectIds=[
                    e["effectId"] for e in self.external_effects
                    if e["requestId"] == request_id
                ])

    def deliver_late_completion(self, completion: Dict[str, Any]) -> Dict[str, Any]:
        slot_id = completion["slotId"]
        slot = self.slots[slot_id]
        released_request = slot.get("currentRequestId")
        released_tenant = slot.get("currentTenantId")
        # Legacy completion handler releases the slot by mutable slot id only.
        slot["currentRequestId"] = None
        slot["currentTenantId"] = None
        event = {
            "completionId": completion["completionId"],
            "lateRequestId": completion["requestId"],
            "slotId": slot_id,
            "releasedCurrentRequestId": released_request,
            "releasedCurrentTenantId": released_tenant,
            "atMs": completion.get("atMs"),
        }
        self.slot_release_events.append(event)
        if released_request and released_request != completion["requestId"]:
            self._incident(
                NaiveCode.LATE_COMPLETION_REUSES_SLOT,
                "late completion released a slot already reused by another request",
                **event)
        return event

    def cancel_by_name(self, task_name: str, signal_tenant: str,
                       at_ms: int = 850) -> Optional[str]:
        target_id = self.name_index.get(task_name)
        if target_id is None:
            return None
        target = self.tasks[target_id]
        target["status"] = "CANCELLED"
        target["terminal"] = "CANCELLED"
        record = {
            "taskName": task_name,
            "signalTenantId": signal_tenant,
            "cancelledRequestId": target_id,
            "cancelledTenantId": target["tenantId"],
            "atMs": at_ms,
        }
        self.cancelled_by_name.append(record)
        if target["tenantId"] != signal_tenant:
            self._incident(
                NaiveCode.CANCEL_BY_NAME_CROSS_TENANT,
                "old CPU name-based cancellation terminated a same-name new tenant task",
                **record)
        return target_id

    def migrate_repeatedly(self, request_id: str, times: int = 5,
                           start_at: int = 400) -> None:
        task = self.tasks[request_id]
        for index in range(times):
            self.migration_queue.append({
                "migrationId": f"naive-mig-{request_id}-{index + 1}",
                "requestId": request_id,
                "tenantId": task["tenantId"],
                "atMs": start_at + index * 100,
                "restart": True,
            })
            task["attempts"] += 1
            task["status"] = "RESTARTING"
        self._incident(
            NaiveCode.MIGRATION_RESTART_NO_TERMINAL,
            "continuous migration restarts leave request without success/failure",
            requestId=request_id, restarts=times, status=task["status"],
            terminal=task["terminal"])

    def flood_migration_queue(self, tenant_id: str, count: int = 128,
                               at_ms: int = 900) -> None:
        self.register_tenant(tenant_id)
        for index in range(count):
            request_id = f"naive-bad-{index:03d}"
            self.admit(request_id, tenant_id, "flaky-retry", at_ms)
            self.migration_queue.append({
                "migrationId": f"naive-flood-{index:03d}",
                "requestId": request_id,
                "tenantId": tenant_id,
                "atMs": at_ms + index,
                "retry": True,
            })

    def schedule_fifo(self, limit: int = 50) -> List[str]:
        scheduled: List[str] = []
        for _ in range(min(limit, len(self.migration_queue))):
            entry = self.migration_queue.pop(0)
            scheduled.append(entry["requestId"])
            self.scheduled.append(entry["requestId"])
        return scheduled

    def run_canonical(self) -> Dict[str, Any]:
        # t=10..160: first task writes external state, completion is stuck.
        self.admit("req-effect-old", "tenant-a", "billing-write", 10)
        self.dispatch("req-effect-old", "slot-1", 100)
        self.execute_external("req-effect-old", 150)
        self.queue_completion_on_old_cpu({
            "completionId": "comp-old-effect",
            "requestId": "req-effect-old",
            "slotId": "slot-1",
            "atMs": 160,
        })

        # t=210..300: old same-name task and cancellation signal.
        self.admit("req-name-old", "tenant-a", "report-job", 30)
        self.dispatch("req-name-old", "slot-2", 110)

        # t=400..800: migration flap never converges.
        self.admit("req-flap", "tenant-a", "migration-flap", 20)
        self.dispatch("req-flap", "slot-2", 120)
        self.migrate_repeatedly("req-flap", times=5)

        # t=300: crash recovery replays snapshot and duplicates effect.
        self.crash_recovery_replay("req-effect-old", 300)

        # t=700: slot-1 and task name are reused by tenant-b.
        self.admit("req-name-new", "tenant-b", "report-job", 700)
        self.dispatch("req-name-new", "slot-1", 710)

        # t=850: stale name cancellation from old CPU hits the new task.
        self.cancel_by_name("report-job", "tenant-a", 850)

        # t=900: late completion releases the reused slot.
        self.deliver_late_completion({
            "completionId": "comp-old-effect",
            "requestId": "req-effect-old",
            "slotId": "slot-1",
            "atMs": 900,
        })

        # Unknown outcome is optimistically marked successful.
        self.admit("req-unknown-naive", "tenant-b", "probe-unknown", 1000)
        self.dispatch("req-unknown-naive", "slot-2", 1010)
        self.execute_external("req-unknown-naive", 1020, outcome="UNKNOWN")

        # Faulty tenant flood fills the unbounded migration queue.
        self.flood_migration_queue("bad-tenant", count=128, at_ms=900)
        self.admit("req-unaffected-b", "tenant-b", "normal-order", 910)
        self.migration_queue.append({
            "migrationId": "mig-unaffected-b",
            "requestId": "req-unaffected-b",
            "tenantId": "tenant-b",
            "atMs": 910,
        })
        pumped = self.schedule_fifo(limit=100)
        unaffected_scheduled = "req-unaffected-b" in pumped
        if not unaffected_scheduled:
            self._incident(
                NaiveCode.MIGRATION_QUEUE_STARVATION,
                "FIFO migration queue spends the scheduling window on faulty tenant retries",
                queueLengthAfterPump=len(self.migration_queue),
                pumpedCount=len(pumped), unaffectedRequestId="req-unaffected-b")
        self._incident(
            NaiveCode.UNBOUNDED_MEMORY,
            "migration queue has no item/byte cap and grows with tenant retries",
            queueLength=len(self.migration_queue), maxItems=None)

        codes = [incident["code"] for incident in self.incidents]
        expected = [
            NaiveCode.COMPLETION_STUCK_OLD_QUEUE,
            NaiveCode.DUPLICATE_EXTERNAL_EFFECT,
            NaiveCode.MIGRATION_RESTART_NO_TERMINAL,
            NaiveCode.CANCEL_BY_NAME_CROSS_TENANT,
            NaiveCode.LATE_COMPLETION_REUSES_SLOT,
            NaiveCode.UNKNOWN_TREATED_SUCCESS,
            NaiveCode.MIGRATION_QUEUE_STARVATION,
            NaiveCode.UNBOUNDED_MEMORY,
        ]
        return {
            "passed": all(code in codes for code in expected),
            "incidents": self.incidents,
            "codes": codes,
            "expectedCodes": expected,
            "externalEffectCount": len(self.external_effects),
            "duplicateRequestEffects": {
                request_id: count for request_id, count in {
                    request_id: sum(1 for effect in self.external_effects
                                    if effect["requestId"] == request_id)
                    for request_id in self.tasks
                }.items() if count > 1
            },
            "slotReleaseEvents": self.slot_release_events,
            "cancelledByName": self.cancelled_by_name,
            "flapTerminal": self.tasks["req-flap"]["terminal"],
            "migrationQueueLength": len(self.migration_queue),
            "unaffectedScheduledDuringPump": unaffected_scheduled,
            "oldCompletionQueueLength": len(self.old_cpu_completion_queue),
        }
