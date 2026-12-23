# Hadoop 3.4.2 for the `hadoop` profile (M7, ADR-027): HDFS and YARN on the laptop.
#
# 3.4.2 is the Hadoop release Spark 4.1.4's client is built with, so both sides of HDFS and YARN
# speak the same version. The `lean` image leaves out the cloud SDKs, which HDFS and YARN do
# not need. Its own Java is 11 (fine for the daemons).
#
# Pinned by tag AND digest; record changes in infrastructure/VERSIONS.md.

FROM apache/hadoop:3.4.2-lean@sha256:27eb85ba5765b79fd0cde5a245579a3c5ab93799016a44dd0c447a13e64cb790 AS hadoop

# A data directory owned by the daemons' user: a named volume mounted below it starts with
# this owner, so the NameNode can format it and the DataNode can write blocks.
USER root
RUN mkdir -p /data/hdfs/name /data/hdfs/data /data/yarn && chown -R hadoop:users /data
USER hadoop

# The NodeManager runs Spark's executors, which need what the Spark image has: Java 21 (Spark 4
# needs 17 or newer) and the Python 3.12 environment with the project's dependencies. They are
# copied from `edl/spark:dev`, so build the `spark` service first. Jobs point at them with
# spark.executorEnv.JAVA_HOME and PYSPARK_PYTHON (infrastructure/docker/spark/edl-spark-submit).
FROM hadoop AS nodemanager
COPY --from=edl/spark:dev /opt/java/openjdk /opt/java21
COPY --from=edl/spark:dev /opt/python /opt/python
COPY --from=edl/spark:dev /opt/edl-venv /opt/edl-venv
