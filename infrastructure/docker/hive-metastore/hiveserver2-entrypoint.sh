#!/usr/bin/env bash
# Start HiveServer2 over the shared Iceberg catalog (M7, ADR-027).
#
# The site file is written here from the environment, as the Spark launcher does, so the storage
# key never sits in a file in the repository. HiveServer2 reads with Trino's read-only identity:
# both are read-only query engines over the same tables (spec §6.1).
#
# Runs as root for one thing first. Hive 3's metastore client replaces the host in
# HIVE_METASTORE_URI by its reverse-DNS name, which Docker answers as
# `<container>.<project>_default`, and then refuses the `_` in it. With the address pinned in
# /etc/hosts, the reverse lookup answers the plain name instead.
set -euo pipefail

: "${HIVE_HOME:?HIVE_HOME is not set}"
: "${HIVE_METASTORE_URI:?HIVE_METASTORE_URI is not set}"
: "${S3_ENDPOINT:?S3_ENDPOINT is not set}"
: "${S3_ACCESS_KEY_TRINO:?S3_ACCESS_KEY_TRINO is not set}"
: "${S3_SECRET_KEY_TRINO:?S3_SECRET_KEY_TRINO is not set}"

host_port="${HIVE_METASTORE_URI#thrift://}"
metastore_host="${host_port%%:*}"
for _ in $(seq 1 30); do
    address="$(getent ahostsv4 "${metastore_host}" | awk 'NR == 1 {print $1}')"
    [ -n "${address}" ] && break
    sleep 2
done
if [ -z "${address:-}" ]; then
    echo "error: cannot resolve ${metastore_host}" >&2
    exit 1
fi
echo "${address} ${metastore_host}" >> /etc/hosts

xml() { printf '%s' "$1" | sed -e 's/&/\&amp;/g' -e 's/</\&lt;/g' -e 's/>/\&gt;/g'; }
property() { printf '  <property><name>%s</name><value>%s</value></property>\n' "$1" "$(xml "$2")"; }

{
    echo '<?xml version="1.0" encoding="UTF-8"?>'
    echo '<!-- Written by edl-hiveserver2-entrypoint at start; not a file in the repository. -->'
    echo '<configuration>'
    property hive.metastore.uris "${HIVE_METASTORE_URI}"
    property hive.server2.thrift.bind.host 0.0.0.0
    property hive.server2.thrift.port 10000
    property hive.server2.authentication NONE
    property hive.server2.enable.doAs false
    property hive.server2.webui.port 0
    # Iceberg tables through the runtime's storage handler; small reads without a job.
    property iceberg.engine.hive.enabled true
    property hive.fetch.task.conversion more
    # Aggregates run in HiveServer2's own JVM. Vectorized reads would go through Hive's own
    # Parquet reader, which needs native zstd in libhadoop; the Iceberg reader does not.
    property hive.execution.engine mr
    property mapreduce.framework.name local
    property hive.exec.submit.local.task.via.child false
    property hive.vectorized.execution.enabled false
    property hive.exec.scratchdir /tmp/hive/scratch
    property hive.exec.local.scratchdir /tmp/hive/local
    property hive.downloaded.resources.dir /tmp/hive/resources
    property fs.s3a.impl org.apache.hadoop.fs.s3a.S3AFileSystem
    property fs.s3a.endpoint "${S3_ENDPOINT}"
    property fs.s3a.endpoint.region "${S3_REGION:-us-east-1}"
    property fs.s3a.path.style.access true
    property fs.s3a.connection.ssl.enabled false
    property fs.s3a.aws.credentials.provider org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
    property fs.s3a.access.key "${S3_ACCESS_KEY_TRINO}"
    property fs.s3a.secret.key "${S3_SECRET_KEY_TRINO}"
    echo '</configuration>'
} > "${HIVE_HOME}/conf/hive-site.xml"
chown hive:hive "${HIVE_HOME}/conf/hive-site.xml"
chmod 600 "${HIVE_HOME}/conf/hive-site.xml"

# Started directly, as the metastore is: `bin/hive` insists on a separate Hadoop installation.
exec setpriv --reuid=hive --regid=hive --init-groups \
    java ${HIVE_OPTS:--Xmx512m} -XX:+UseSerialGC -Dhive.log.dir="${HIVE_HOME}/logs" \
    -cp "${HIVE_HOME}/conf:${HIVE_HOME}/lib/*" org.apache.hive.service.server.HiveServer2
