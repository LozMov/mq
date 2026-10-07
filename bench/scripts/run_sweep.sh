#!/usr/bin/env bash
# Full mq vs libzmq sweep. Usage: bench/scripts/run_sweep.sh [build-dir] [extra mq_bench args...]
# Optional CPU pinning: PIN=2 bench/scripts/run_sweep.sh   (uses CPUs 2..5)
set -euo pipefail
BUILD=${1:-build}
shift || true
OUT=${OUT:-bench-results-$(date +%Y%m%d-%H%M%S).csv}
ARGS=(--runs "${RUNS:-5}" --csv "$OUT")
if [[ -n "${PIN:-}" ]]; then ARGS+=(--pin "$PIN"); fi
"$BUILD/bench/mq_bench" "${ARGS[@]}" "$@"
