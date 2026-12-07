#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

log() {
    echo "$(date '+%Y-%m-%d %H:%M:%S') [INFO] $*"
}

usage() {
    echo "Usage: $0 <table> <batch_date YYYY-MM-DD>" >&2
    exit 2
}

main() {
    [[ $# -eq 2 ]] || usage
    local table="$1"
    local batch_date="$2"

    log "Import start: table=${table} batch_date=${batch_date}"
    "${PROJECT_ROOT}/.venv/bin/python" "${PROJECT_ROOT}/scripts/import_table.py" \
        --table "${table}" --batch-date "${batch_date}"
    log "Import done: table=${table} batch_date=${batch_date}"
}

main "$@"
