#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
PYTHON="${PYTHON_BIN:-python3.14}"
CONSTRAINTS="https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.14.txt"

if ! command -v "$PYTHON" >/dev/null 2>&1; then
    printf 'Python 3.14 est requis. Installez-le sans modifier le Python système.\\n' >&2
    exit 1
fi

if [[ ! -x "$ROOT/.venv/bin/python" ]]; then
    "$PYTHON" -m venv "$ROOT/.venv"
fi
"$ROOT/.venv/bin/python" -m pip install --constraint "$CONSTRAINTS" -r "$ROOT/requirements.txt"

if [[ ! -f "$ROOT/.env" ]]; then
    cp "$ROOT/.env.example" "$ROOT/.env"
    chmod 600 "$ROOT/.env"
    printf 'Créé .env depuis .env.example. Remplissez les secrets puis relancez setup.sh.\\n'
    exit 2
fi

if ! command -v psql >/dev/null 2>&1; then
    printf 'PostgreSQL manque. Dans un terminal Ubuntu, exécutez :\\n' >&2
    printf '  sudo apt update\\n  sudo apt install postgresql postgresql-contrib\\n' >&2
    printf 'Puis relancez scripts/setup.sh.\\n' >&2
    exit 3
fi

sudo service postgresql start
"$ROOT/.venv/bin/python" -m scripts.provision_databases
"$ROOT/.venv/bin/python" -m scripts.initialize_project_db
"$ROOT/.venv/bin/python" -m scripts.airflow_command db migrate

set -a
# shellcheck disable=SC1091
source "$ROOT/.env"
set +a
if [[ -z "${AIRFLOW_ADMIN_PASSWORD:-}" || "$AIRFLOW_ADMIN_PASSWORD" == replace_with_* ]]; then
    printf 'Définissez AIRFLOW_ADMIN_PASSWORD dans .env puis relancez setup.sh.\\n' >&2
    exit 4
fi

if ! "$ROOT/.venv/bin/python" -m scripts.airflow_command users list \
    | grep -Fq -- "$AIRFLOW_ADMIN_USERNAME"; then
    "$ROOT/.venv/bin/python" -m scripts.airflow_command users create \
        --username "$AIRFLOW_ADMIN_USERNAME" \
        --password "$AIRFLOW_ADMIN_PASSWORD" \
        --firstname "${AIRFLOW_ADMIN_FIRSTNAME:-Pipeline}" \
        --lastname "${AIRFLOW_ADMIN_LASTNAME:-Admin}" \
        --role Admin \
        --email "$AIRFLOW_ADMIN_EMAIL"
fi

printf 'Installation terminée. Démarrez avec scripts/start_airflow.sh.\\n'
