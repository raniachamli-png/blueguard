#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
PID_DIR="${AIRFLOW_PID_DIR:-$ROOT/airflow_home/pids}"

for name in dag-processor dataset-api api-server scheduler; do
    pid_file="$PID_DIR/$name.pid"
    [[ -f "$pid_file" ]] || continue
    pid="$(<"$pid_file")"
    if [[ ! "$pid" =~ ^[0-9]+$ ]]; then
        printf 'Invalid PID file: %s\n' "$pid_file" >&2
        exit 1
    fi
    if kill -0 "$pid" 2>/dev/null; then
        kill "$pid"
        printf 'Stopped %s (pid %s).\n' "$name" "$pid"
    fi
    rm -f -- "$pid_file"
done
