#!/usr/bin/env bash
# One-shot Superset initialisation for the `bi` profile (M6, spec §15.2).
# Runs in the same image as the Superset web service, after superset-db is healthy.
set -euo pipefail

for name in SUPERSET_SECRET_KEY SUPERSET_DB_PASSWORD SUPERSET_ADMIN_PASSWORD SUPERSET_ANALYST_PASSWORD; do
    value="${!name:-}"
    if [ -z "$value" ]; then
        echo "ERROR: $name is empty; set it in .env (copy .env.example)" >&2
        exit 1
    fi
done

echo "Superset init: applying metadata database migrations"
superset db upgrade

echo "Superset init: creating roles and permissions"
superset init

echo "Superset init: users, Trino Gold connection, analyst role and example dashboard"
python /opt/superset/init.py

echo "Superset init: complete"
