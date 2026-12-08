#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
PYTHON="$ROOT/.venv/bin/python"
LOG_DIR="$ROOT/logs"
PID_DIR="${AIRFLOW_PID_DIR:-$ROOT/airflow_home/pids}"

if ! command -v psql >/dev/null 2>&1; then
    printf 'PostgreSQL Ubuntu n’est pas installé; exécutez scripts/setup.sh.\n' >&2
    exit 1
fi
sudo service postgresql start
"$PYTHON" -m scripts.airflow_command db check
mkdir -p "$LOG_DIR" "$PID_DIR"

start_process() {
    local name="$1"
    shift
    local pid_file="$PID_DIR/$name.pid"
    if [[ -f "$pid_file" ]]; then
        local old_pid
        old_pid="$(<"$pid_file")"
        if [[ "$old_pid" =~ ^[0-9]+$ ]] && kill -0 "$old_pid" 2>/dev/null; then
            printf '%s is already running (pid %s).\n' "$name" "$old_pid"
            return
        fi
        rm -f -- "$pid_file"
    fi
    nohup "$@" >"$LOG_DIR/$name.log" 2>&1 &
    printf '%s\n' "$!" >"$pid_file"
    printf 'Started %s (pid %s).\n' "$name" "$(<"$pid_file")"
}

start_process dag-processor "$PYTHON" -m scripts.airflow_command dag-processor
start_process scheduler "$PYTHON" -m scripts.airflow_command scheduler
start_process api-server "$PYTHON" -m scripts.airflow_command api-server
start_process dataset-api "$PYTHON" -m uvicorn src.api_server:app \
    --app-dir "$ROOT" --host 127.0.0.1 --port 8000
