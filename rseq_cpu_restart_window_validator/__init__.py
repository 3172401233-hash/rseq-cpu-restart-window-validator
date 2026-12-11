"""Deterministic validator for the rseq CPU restart/migration window.

The package is a zero-dependency executable reference model.  It models the
three queues named in the task, generation-fenced ownership, idempotent
external effects, recovery reconciliation, tenant fair sharing, bounded
memory and SLO gates.
"""

from .acceptance import AcceptanceReport, run_acceptance
from .coordinator import RuntimeCoordinator
from .limits import ResourceLimits
from .legacy import NaiveRuntime
from .performance import SLOBenchmarkResult, run_slo_benchmark
from .scenarios import (
    CanonicalScenarioReport,
    CapacityStressReport,
    ChaosCampaignReport,
    run_canonical_scenario,
    run_capacity_stress,
    run_chaos_campaign,
)

__version__ = "0.1.0"

__all__ = [
    "AcceptanceReport",
    "CanonicalScenarioReport",
    "CapacityStressReport",
    "ChaosCampaignReport",
    "NaiveRuntime",
    "ResourceLimits",
    "RuntimeCoordinator",
    "SLOBenchmarkResult",
    "run_acceptance",
    "run_canonical_scenario",
    "run_capacity_stress",
    "run_chaos_campaign",
    "run_slo_benchmark",
]
