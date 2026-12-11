"""Hard resource limits used by every state surface."""

from __future__ import annotations

from dataclasses import dataclass, replace


@dataclass(frozen=True)
class ResourceLimits:
    """Count and estimated-byte caps for all runtime state.

    The defaults are intentionally small enough for deterministic tests and
    campaigns while still permitting the canonical incident workload.
    """

    cpu_count: int = 4
    slots_per_cpu: int = 4

    admission_queue_max_items: int = 512
    admission_queue_max_bytes: int = 524_288

    cpu_queue_max_items_per_cpu: int = 256
    cpu_queue_max_bytes_per_cpu: int = 262_144

    migration_queue_max_items: int = 1024
    migration_queue_max_bytes: int = 4_194_304
    migration_queue_per_tenant_items: int = 128

    migration_records_max_items: int = 4096
    migration_records_max_bytes: int = 4_194_304

    completion_events_max_items: int = 8192
    completion_events_max_bytes: int = 8_388_608

    cancellation_requests_max_items: int = 4096
    cancellation_requests_max_bytes: int = 2_097_152

    recovery_snapshots_max_items: int = 1024
    recovery_snapshots_max_bytes: int = 4_194_304

    requests_max_items: int = 8192
    requests_max_bytes: int = 8_388_608
    attempts_max_items: int = 16_384
    attempts_max_bytes: int = 8_388_608
    slots_max_items: int = 256
    slots_max_bytes: int = 262_144
    tenants_max_items: int = 64
    cpus_max_items: int = 64
    workers_max_items: int = 256
    effects_max_items: int = 16_384
    effects_max_bytes: int = 8_388_608
    audit_max_items: int = 12_000
    audit_max_bytes: int = 12_000_000

    max_migration_restarts: int = 3
    max_attempt_restarts: int = 3
    recovery_deadline_ms: int = 2_000
    terminal_deadline_ms: int = 5_000

    throughput_ratio_min: float = 0.80
    p99_ratio_max: float = 1.15
    fair_share_ratio_min: float = 0.90
    max_unaffected_wait_ms: int = 2_000

    def with_overrides(self, **overrides: object) -> "ResourceLimits":
        return replace(self, **overrides)  # type: ignore[arg-type]

    @classmethod
    def tiny(cls) -> "ResourceLimits":
        """Caps used by capacity tests to force rejection and accounting."""
        return cls(
            cpu_count=2,
            slots_per_cpu=2,
            admission_queue_max_items=4,
            admission_queue_max_bytes=4_096,
            cpu_queue_max_items_per_cpu=4,
            cpu_queue_max_bytes_per_cpu=4_096,
            migration_queue_max_items=8,
            migration_queue_max_bytes=8_192,
            migration_queue_per_tenant_items=3,
            migration_records_max_items=8,
            migration_records_max_bytes=8_192,
            completion_events_max_items=8,
            completion_events_max_bytes=8_192,
            cancellation_requests_max_items=6,
            cancellation_requests_max_bytes=4_096,
            recovery_snapshots_max_items=4,
            recovery_snapshots_max_bytes=4_096,
            requests_max_items=12,
            requests_max_bytes=12_000,
            attempts_max_items=16,
            attempts_max_bytes=16_000,
            slots_max_items=8,
            slots_max_bytes=8_192,
            tenants_max_items=4,
            cpus_max_items=4,
            workers_max_items=8,
            effects_max_items=12,
            effects_max_bytes=12_000,
            audit_max_items=32,
            audit_max_bytes=32_000,
            max_migration_restarts=2,
        )
