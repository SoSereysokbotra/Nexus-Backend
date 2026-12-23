# Hive Metastore: the Iceberg catalog shared by Spark (M2) and Trino (M3) — spec §15.4.2.
#
# Why 3.1.3 and not the newest release: Iceberg's Hive catalog client is compiled against
# Hive 2.3 and calls the Thrift method `get_table`, which Hive 4 removed (HIVE-26537). Against
# a Hive 4 metastore every table operation fails with
# `TApplicationException: Invalid method name: 'get_table'`. HMS 3.1 is the newest line that
# still serves the call, and it is the version most Iceberg-on-Hive deployments run.
#
# The Apache Hive tarball is used because there is no official `standalone-metastore` image
# for 3.x, and it expects a separate Hadoop installation. Instead of the Hadoop tarball (about
# 300 MB), the five Hadoop modules the metastore actually loads are taken from Maven Central —
# the same place every other jar in this image comes from — plus hadoop-aws (S3A) and the AWS
# SDK bundle, all at Hadoop 3.1.0, the release Hive 3.1.3 was built against.
#
# Pinned by tag AND digest; record changes in infrastructure/VERSIONS.md.

FROM eclipse-temurin:8-jre-jammy@sha256:06a8d63a1eadcea9d40af631e1a1ae98a89610d1c077f768f80a39fd37a9db12 AS metastore

USER root

ARG HIVE_VERSION=3.1.3
# archive.apache.org is the only official host of retired releases and it is often slow
# (40–250 KB/s, with stalls, for a 327 MB file). Any Apache mirror that keeps 3.1.3 can be named
# instead in .env (HIVE_MIRROR); the checksum below is Apache's published one, so a mirror
# cannot swap the file.
ARG HIVE_MIRROR=https://archive.apache.org/dist
# Used in turn with HIVE_MIRROR when a try is too slow: a mirror that keeps 3.1.3. A CI run on
# 2026-12-23 crawled for 43 minutes on the archive alone, until the job's time limit cancelled it.
ARG HIVE_FALLBACK_MIRROR=https://repo.huaweicloud.com/apache
ARG HIVE_TARBALL_SHA256=0c9b6a6359a7341b6029cc9347435ee7b379f93846f779d710b13f795b54bb16
ARG HADOOP_VERSION=3.1.0
ARG AWS_SDK_BUNDLE_VERSION=1.11.271
ARG POSTGRES_JDBC_VERSION=42.7.8
ARG POSTGRES_JDBC_SHA256=2a32a9dcbc42d67a50ad3a0de5efd102c8d2be46720045f2cbd6689f160ab7c7

ENV HIVE_HOME=/opt/hive \
    HIVE_CONF_DIR=/opt/hive/conf \
    PATH=/opt/hive/bin:$PATH

# Every download is checksum-verified: a truncated or swapped jar fails the build instead
# of the first Spark job.
RUN set -eux; \
    tarball="hive/hive-${HIVE_VERSION}/apache-hive-${HIVE_VERSION}-bin.tar.gz"; \
    # A try ends after 3 minutes, or when the speed stays under 100 KB/s for 30 s; the next try
    # continues the same file (-C -) from the other host, so a host that crawls just above the
    # limit cannot hold the build. Both serve the same bytes, and the checksum checks the whole
    # file. No new try starts after 30 minutes: the build fails instead of hanging.
    rm -f /tmp/hive.tar.gz; \
    deadline=$(( $(date +%s) + 1800 )); try=0; \
    until curl -fsSL -C - --max-time 180 --speed-limit 100000 --speed-time 30 -o /tmp/hive.tar.gz \
            "$(if [ $((try % 2)) -eq 0 ]; then echo "${HIVE_MIRROR}"; else echo "${HIVE_FALLBACK_MIRROR}"; fi)/${tarball}"; do \
        try=$((try + 1)); \
        if [ "$(date +%s)" -ge "${deadline}" ]; then echo "Hive download not finished after 30 minutes" >&2; exit 1; fi; \
        sleep 2; \
    done; \
    echo "${HIVE_TARBALL_SHA256}  /tmp/hive.tar.gz" | sha256sum -c -; \
    maven=https://repo1.maven.org/maven2; \
    fetch() { curl -fsSL -o "$2" "$1"; echo "$3  $2" | sha1sum -c -; }; \
    tar -xzf /tmp/hive.tar.gz -C /opt; \
    mv "/opt/apache-hive-${HIVE_VERSION}-bin" "${HIVE_HOME}"; \
    rm /tmp/hive.tar.gz; \
    # SHA-1 is what Maven Central publishes for these artifacts; the values are for 3.1.0.
    for pair in hadoop-common:c0fe6f7cd9fd96e227f7d71f6a966cf650b5b5aa \
                hadoop-auth:aac129a6b51c08d0c2efb8bd8f167ce3505b9100 \
                hadoop-annotations:9725f93909375d84510a8af1e711d474c641b225 \
                hadoop-hdfs-client:e86977a712e54f4dca92d33e1ffd580658df5453 \
                hadoop-mapreduce-client-core:0c3607c2d4c8e244084ea5957fb5271969865ac3 \
                hadoop-aws:6cb68b4e819ee8ca9b8b4b74847cd58feee74121; do \
        module="${pair%%:*}"; jar="${module}-${HADOOP_VERSION}.jar"; \
        fetch "$maven/org/apache/hadoop/${module}/${HADOOP_VERSION}/${jar}" \
            "${HIVE_HOME}/lib/${jar}" "${pair#*:}"; \
    done; \
    # Hadoop 3.1.0 runtime dependencies that Hive's lib/ does not ship (Hive expects them from
    # the Hadoop installation): versions are the ones hadoop-project 3.1.0 pins.
    for dep in com/fasterxml/woodstox/woodstox-core/5.0.3:10aa199207fda142eff01cd61c69244877d71770 \
               org/codehaus/woodstox/stax2-api/3.1.4:ac19014b1e6a7c08aad07fe114af792676b685b7 \
               org/apache/commons/commons-configuration2/2.1.1:d97d5b3f8b58c52730d47e1a63c8d3258f41ca6c \
               com/google/re2j/re2j/1.1:d716952ab58aa4369ea15126505a36544d50a333 \
               org/apache/htrace/htrace-core4/4.1.0-incubating:12b3e2adda95e8c41d9d45d33db075137871d2e2 \
               commons-beanutils/commons-beanutils/1.9.3:c845703de334ddc6b4b3cd26835458cb1cba1f3d \
               commons-collections/commons-collections/3.2.2:8ad72fe39fa8c91eaaf12aadb21e0c3661fe26d5 \
               org/slf4j/slf4j-api/1.7.25:da76ca59f6a57ee3102f8f9bd9cee742973efa8a; do \
        coords="${dep%%:*}"; version="${coords##*/}"; artifact="$(basename "$(dirname "$coords")")"; \
        fetch "$maven/${coords}/${artifact}-${version}.jar" \
            "${HIVE_HOME}/lib/${artifact}-${version}.jar" "${dep#*:}"; \
    done; \
    fetch "$maven/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
        "${HIVE_HOME}/lib/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
        "05c0c374c27dba1a8dbe8d6b21d4f79da8811f81"; \
    # Hive 3.1.3 bundles a 2016 driver (9.4.1208) that cannot do SCRAM, Postgres 17's default
    # password authentication; it would win on the classpath, so it is removed.
    rm -f "${HIVE_HOME}"/lib/postgresql-9.*.jar; \
    curl -fsSL -o "${HIVE_HOME}/lib/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
        "$maven/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar"; \
    echo "${POSTGRES_JDBC_SHA256}  ${HIVE_HOME}/lib/postgresql-${POSTGRES_JDBC_VERSION}.jar" | sha256sum -c -; \
    groupadd --system hive; \
    useradd --system --gid hive --home-dir "${HIVE_HOME}" hive; \
    mkdir -p "${HIVE_HOME}/warehouse" "${HIVE_HOME}/logs"; \
    chown -R hive:hive "${HIVE_HOME}/warehouse" "${HIVE_HOME}/logs" "${HIVE_HOME}/conf" "${HIVE_HOME}/lib"

COPY entrypoint.sh /usr/local/bin/edl-metastore-entrypoint
RUN chmod 755 /usr/local/bin/edl-metastore-entrypoint

USER hive
WORKDIR ${HIVE_HOME}

EXPOSE 9083

ENTRYPOINT ["/usr/local/bin/edl-metastore-entrypoint"]

# --------------------------------------------------------------------------------------------
# HiveServer2 (M7, ADR-027): the same Hive 3.1.3, as a second SQL engine over the same catalog.
#
# * Iceberg's Hive runtime 1.6.1: the last one built for Java 8 (1.7.x needs Java 11, Hive 3.1.3
#   runs on Java 8 only). It reads the tables Spark writes with Iceberg 1.12 (format v2).
# * Hive's own zstd-jni 1.3.2 is removed: the runtime carries zstd-jni 1.5.0, and the two mixed
#   on one classpath break every read of our zstd-compressed Parquet.
# * Five Hadoop 3.1.0 jars for Hive's local MapReduce runner, which aggregates need
#   (`mapreduce.framework.name=local`; no YARN for Hive).
#
# Build with `--target hiveserver2`; the metastore service builds `--target metastore`.
FROM metastore AS hiveserver2

USER root

ARG ICEBERG_HIVE_RUNTIME_VERSION=1.6.1
ARG HADOOP_VERSION=3.1.0

RUN set -eux; \
    maven=https://repo1.maven.org/maven2; \
    fetch() { curl -fsSL -o "$2" "$1"; echo "$3  $2" | sha1sum -c -; }; \
    fetch "$maven/org/apache/iceberg/iceberg-hive-runtime/${ICEBERG_HIVE_RUNTIME_VERSION}/iceberg-hive-runtime-${ICEBERG_HIVE_RUNTIME_VERSION}.jar" \
        "${HIVE_HOME}/lib/iceberg-hive-runtime-${ICEBERG_HIVE_RUNTIME_VERSION}.jar" \
        "432edc10ef0de6982557f7864c54f3b08a37238d"; \
    for pair in hadoop-mapreduce-client-common:95722e2f0c9d20353205a986e5f479e1ca097668 \
                hadoop-mapreduce-client-jobclient:45cae396af15fa496e17c3f03fb21b755c8c4dd6 \
                hadoop-yarn-api:f0314f8608f3f9ab1e0b2b576d57b1862a1159bd \
                hadoop-yarn-common:90da21deee17ad46cb2e6103183eff40aff490b5 \
                hadoop-yarn-client:2e5827546fe836688518ffb22fd85456b7408e2f; do \
        module="${pair%%:*}"; jar="${module}-${HADOOP_VERSION}.jar"; \
        fetch "$maven/org/apache/hadoop/${module}/${HADOOP_VERSION}/${jar}" "${HIVE_HOME}/lib/${jar}" "${pair#*:}"; \
    done; \
    rm "${HIVE_HOME}/lib/zstd-jni-1.3.2-2.jar"; \
    mkdir -p /tmp/hive; \
    chown -R hive:hive /tmp/hive "${HIVE_HOME}/conf" "${HIVE_HOME}/lib"

COPY hiveserver2-entrypoint.sh /usr/local/bin/edl-hiveserver2-entrypoint
COPY beeline.sh /usr/local/bin/edl-beeline
RUN chmod 755 /usr/local/bin/edl-hiveserver2-entrypoint /usr/local/bin/edl-beeline

EXPOSE 10000

# Starts as root only to pin the metastore's address in /etc/hosts (see the entrypoint), then
# runs HiveServer2 as `hive`.
ENTRYPOINT ["/usr/local/bin/edl-hiveserver2-entrypoint"]
