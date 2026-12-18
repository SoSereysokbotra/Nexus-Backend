#!/usr/bin/env bash
# Creates the three roles of a source database (spec §4.1, §13). Shared by all three
# PostgreSQL source systems; each container passes its own EDL_* variables.
#
# Runs ONCE, when the container initialises an empty data volume
# (/docker-entrypoint-initdb.d). To re-run: remove the volume.
#
#   <prefix>_owner    owns the database and the public schema. Used ONLY by the service's
#                     Flyway migrations: the only way the schema changes.
#   <prefix>_app      the Spring Boot service at runtime: read/write data, no DDL.
#   <prefix>_extract  the data platform's extractors: read-only, enforced at session level.
#
# The superuser (POSTGRES_USER) is for administration only; no component uses it.
#
# The image's entrypoint SOURCES this file when it is not executable (bind-mounted configs
# may lose the exec bit), so only the shell options the entrypoint itself uses are set:
# no `set -u`, which would leak into the entrypoint.
set -eo pipefail

: "${EDL_ROLE_PREFIX:?EDL_ROLE_PREFIX not set}"
: "${EDL_OWNER_PASSWORD:?EDL_OWNER_PASSWORD not set}"
: "${EDL_APP_PASSWORD:?EDL_APP_PASSWORD not set}"
: "${EDL_EXTRACT_PASSWORD:?EDL_EXTRACT_PASSWORD not set}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v db="$POSTGRES_DB" \
  -v owner_role="${EDL_ROLE_PREFIX}_owner"     -v owner_pw="$EDL_OWNER_PASSWORD" \
  -v app_role="${EDL_ROLE_PREFIX}_app"         -v app_pw="$EDL_APP_PASSWORD" \
  -v extract_role="${EDL_ROLE_PREFIX}_extract" -v extract_pw="$EDL_EXTRACT_PASSWORD" <<'SQL'
CREATE ROLE :"owner_role"   LOGIN PASSWORD :'owner_pw';
CREATE ROLE :"app_role"     LOGIN PASSWORD :'app_pw';
CREATE ROLE :"extract_role" LOGIN PASSWORD :'extract_pw';

-- The owner role owns the database and the schema the tables live in.
ALTER DATABASE :"db" OWNER TO :"owner_role";
ALTER SCHEMA public OWNER TO :"owner_role";

-- Nobody else connects unless granted; the maintenance databases are superuser-only.
REVOKE ALL ON DATABASE :"db" FROM PUBLIC;
REVOKE CONNECT ON DATABASE postgres, template1 FROM PUBLIC;
GRANT CONNECT ON DATABASE :"db" TO :"app_role", :"extract_role";
GRANT USAGE ON SCHEMA public TO :"app_role", :"extract_role";

-- Privileges on tables and sequences the owner creates later (via Flyway).
ALTER DEFAULT PRIVILEGES FOR ROLE :"owner_role" IN SCHEMA public
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO :"app_role";
ALTER DEFAULT PRIVILEGES FOR ROLE :"owner_role" IN SCHEMA public
  GRANT USAGE, SELECT ON SEQUENCES TO :"app_role";
ALTER DEFAULT PRIVILEGES FOR ROLE :"owner_role" IN SCHEMA public
  GRANT SELECT ON TABLES TO :"extract_role";

-- Extractors can never write, even if a grant is added by mistake.
ALTER ROLE :"extract_role" SET default_transaction_read_only = on;
SQL

# Optional Debezium replication role on CDC-enabled databases (policy_db, payment_db; spec §13).
# Table-level SELECT grants (payments / outbox only) and publications are applied by
# scripts/init_cdc.py after Flyway creates the tables.
if [[ -n "${EDL_DEBEZIUM_PASSWORD:-}" ]]; then
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -v db="$POSTGRES_DB" -v dbz_pw="$EDL_DEBEZIUM_PASSWORD" <<'SQL'
CREATE ROLE debezium LOGIN REPLICATION PASSWORD :'dbz_pw';
GRANT CONNECT ON DATABASE :"db" TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
ALTER ROLE debezium SET default_transaction_read_only = on;
SQL
fi

# Optional read-only monitoring role for postgres_exporter (spec §12.1, §13):
# policy_db and payment_db pass it, the others do not. scripts/init_monitoring_roles.py
# creates the same role on volumes initialised before this script existed.
if [[ -n "${EDL_MONITOR_PASSWORD:-}" ]]; then
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -v db="$POSTGRES_DB" -v monitor_pw="$EDL_MONITOR_PASSWORD" <<'SQL'
CREATE ROLE monitor LOGIN PASSWORD :'monitor_pw';
GRANT pg_monitor TO monitor;
GRANT CONNECT ON DATABASE :"db" TO monitor;
ALTER ROLE monitor SET default_transaction_read_only = on;
SQL
fi

echo "edl: created roles ${EDL_ROLE_PREFIX}_owner, ${EDL_ROLE_PREFIX}_app, ${EDL_ROLE_PREFIX}_extract${EDL_MONITOR_PASSWORD:+, monitor}${EDL_DEBEZIUM_PASSWORD:+, debezium} in ${POSTGRES_DB}"
