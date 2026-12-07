#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PYSPARK_PYTHON="${PROJECT_ROOT}/.venv/bin/python"

log() {
    echo "$(date '+%Y-%m-%d %H:%M:%S') [INFO] $*"
}

usage() {
    echo "Usage: $0 <batch_date YYYY-MM-DD> [hold_seconds]" >&2
    exit 2
}

main() {
    [[ $# -ge 1 && $# -le 2 ]] || usage
    local batch_date="$1"
    local hold_seconds="${2:-0}"

    log "Spark job start: batch_date=${batch_date} hold_seconds=${hold_seconds}"
    # No 'exec' here, so this shell stays visible in the process tree.
    "${PROJECT_ROOT}/.venv/bin/spark-submit" \
        --master "local[2]" \
        "${PROJECT_ROOT}/jobs/sales_summary.py" \
        --batch-date "${batch_date}" \
        --hold-seconds "${hold_seconds}"
    log "Spark job done: batch_date=${batch_date}"
}

main "$@"
