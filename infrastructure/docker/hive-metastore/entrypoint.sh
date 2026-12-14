#!/usr/bin/env bash
# Start the Hive Metastore with the generated site file (spec §15.4.2).
#
# The site file holds the catalog database password and the S3A key pair, so it is generated
# into infrastructure/hive/generated/ (git-ignored) and copied into Hive's conf directory at
# start. The schema tool creates the schema on a fresh database; later starts only upgrade.
#
# The JVM is started directly, not through `bin/hive`: that script insists on a separate
# Hadoop installation to build its classpath, while every Hadoop jar the metastore needs
# already sits next to Hive's own jars in `lib/`.
set -euo pipefail

: "${METASTORE_CONF_DIR:=/opt/edl-metastore-conf}"
: "${HIVE_HOME:?HIVE_HOME is not set}"

if [ ! -f "${METASTORE_CONF_DIR}/hive-site.xml" ]; then
    echo "error: ${METASTORE_CONF_DIR}/hive-site.xml is missing" >&2
    echo "       run: uv run scripts/init_metastore_config.py" >&2
    exit 1
fi
cp "${METASTORE_CONF_DIR}/hive-site.xml" "${HIVE_HOME}/conf/hive-site.xml"

classpath="${HIVE_HOME}/conf:${HIVE_HOME}/lib/*"
java_opts=("${HIVE_OPTS:--Xmx512m}" -XX:+UseSerialGC -Dhive.log.dir="${HIVE_HOME}/logs")

schema_tool() {
    java "${java_opts[@]}" -cp "${classpath}" \
        org.apache.hadoop.hive.metastore.tools.MetastoreSchemaTool -dbType postgres "$@"
}

if [ "${METASTORE_INIT_SCHEMA:-true}" = "true" ]; then
    # Hive 3.1 has no `-initOrUpgradeSchema`: a fresh database is created by -initSchema and
    # any later start goes through -upgradeSchema, which is a no-op on a current schema.
    if ! schema_tool -initSchema; then
        echo "schema already present or init failed; upgrading instead"
        schema_tool -upgradeSchema
    fi
fi

exec java "${java_opts[@]}" -cp "${classpath}" \
    org.apache.hadoop.hive.metastore.HiveMetaStore
