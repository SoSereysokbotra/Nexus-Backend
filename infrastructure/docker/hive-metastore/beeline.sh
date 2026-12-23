#!/usr/bin/env bash
# Beeline against this HiveServer2, without a Hadoop installation (M7, ADR-027):
#     docker compose --profile catalog --profile hive exec hiveserver2 edl-beeline -e "SELECT count(*) FROM gold.claims_analytics"
exec java -Xmx256m -cp "${HIVE_HOME}/lib/*" org.apache.hive.beeline.BeeLine \
    -u "jdbc:hive2://127.0.0.1:10000/default" -n "${BEELINE_USER:-analyst}" "$@"
