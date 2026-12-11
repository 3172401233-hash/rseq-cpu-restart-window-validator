#!/usr/bin/env bash
# One-command verification: compile, unit tests, strict acceptance report.
set -euo pipefail

cd "$(dirname "$0")"

PYTHON="${PYTHON:-python3}"

echo "== Python =="
"$PYTHON" --version

echo "== compileall =="
"$PYTHON" -m compileall -q rseq_cpu_restart_window_validator tests validate.py

echo "== unit tests =="
"$PYTHON" -m unittest discover -s tests -p 'test_*.py' -v

echo "== strict acceptance =="
mkdir -p artifacts
"$PYTHON" -m rseq_cpu_restart_window_validator acceptance \
  --strict \
  --profile standard \
  --output artifacts/rseq-cpu-restart-window-report.json

echo "== acceptance summary =="
"$PYTHON" - <<'PY'
import json
from pathlib import Path

report = json.loads(Path("artifacts/rseq-cpu-restart-window-report.json").read_text(encoding="utf-8"))
assert report["passed"] is True, report.get("summary")
assert report["summary"]["failedChecks"] == 0
print(
    f"acceptance {report['summary']['passedChecks']}/{report['summary']['totalChecks']} checks passed; "
    f"profile={report['profile']} elapsed={report['summary']['elapsedMs']}ms"
)
slo = report["slo"]
print(
    "SLO: throughput_ratio="
    f"{slo['medianThroughputRatio']:.4f} (gate >= {slo['thresholds']['throughputRatioMin']}); "
    f"p99_ratio={slo['medianP99Ratio']:.4f} (gate <= {slo['thresholds']['p99RatioMax']}); "
    f"real_hotloop={slo['realOpsPerSecond']:.1f} ops/s"
)
chaos = report["chaos"]["summary"]
print(
    f"chaos: seeds={chaos['seeds']} operations={chaos['totalOperations']} "
    f"max_terminal_latency={chaos['maxTerminalLatencyMs']}ms "
    f"max_recovery_wall={chaos['maxRecoveryWallMs']:.3f}ms "
    f"violations={chaos['violationCount']}"
)
PY

echo "ALL CHECKS PASSED"
