# Spark for Bronze -> Silver -> Gold (spec §15.4.2, §15.4.4).
#
# The official image, plus the jars Iceberg-on-S3 needs: hadoop-aws (S3A), the AWS SDK v2
# bundle that hadoop-aws 3.4.2 was built against, the Iceberg Spark runtime, and
# spark-hadoop-cloud (the S3A path committer that Spark's commit protocol names).
# Versions are pinned to each other: they must match the Hadoop that Spark bundles and the
# Scala/Spark line of the Iceberg artifact. Record changes in infrastructure/VERSIONS.md.
#
# One image for every role (M3): the standalone master and worker run Spark's launcher
# (infrastructure/compose/spark.yml), and a job's client runs the entrypoint below. Nothing
# in a job depends on the deployment mode; SPARK_MASTER=local[2] still runs it alone.
#
# Pinned by tag AND digest; the entrypoint turns the environment into spark-submit flags
# (infrastructure/docker/spark/edl-spark-submit).

FROM apache/spark:4.1.4-scala2.13-java21-python3-ubuntu@sha256:847f91f8bb2f28d632064dfe632d423020f8fd60b27c7704c0e5bf5b0c6432c7

ARG HADOOP_VERSION=3.4.2
ARG AWS_SDK_BUNDLE_VERSION=2.29.52
ARG ICEBERG_VERSION=1.12.0
ARG SPARK_VERSION=4.1.4
ARG SPARK_SERIES=4.1
ARG SCALA_VERSION=2.13
ARG KAFKA_CLIENTS_VERSION=3.9.1
ARG COMMONS_POOL2_VERSION=2.12.1

USER root

# Maven Central publishes a .sha1 next to every artifact; each download is checked against
# it, so a truncated or swapped jar fails the build instead of the first Spark job.
RUN set -eux; \
    maven=https://repo1.maven.org/maven2; \
    fetch() { \
        curl -fsSL -o "/opt/spark/jars/$2" "$1"; \
        curl -fsSL -o "/tmp/$2.sha1" "$1.sha1"; \
        echo "$(cat /tmp/$2.sha1)  /opt/spark/jars/$2" | sha1sum -c -; \
        rm "/tmp/$2.sha1"; \
    }; \
    fetch "$maven/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar" \
          "hadoop-aws-${HADOOP_VERSION}.jar"; \
    fetch "$maven/software/amazon/awssdk/bundle/${AWS_SDK_BUNDLE_VERSION}/bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
          "bundle-${AWS_SDK_BUNDLE_VERSION}.jar"; \
    fetch "$maven/org/apache/iceberg/iceberg-spark-runtime-${SPARK_SERIES}_${SCALA_VERSION}/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_SERIES}_${SCALA_VERSION}-${ICEBERG_VERSION}.jar" \
          "iceberg-spark-runtime-${SPARK_SERIES}_${SCALA_VERSION}-${ICEBERG_VERSION}.jar"; \
    fetch "$maven/org/apache/spark/spark-hadoop-cloud_${SCALA_VERSION}/${SPARK_VERSION}/spark-hadoop-cloud_${SCALA_VERSION}-${SPARK_VERSION}.jar" \
          "spark-hadoop-cloud_${SCALA_VERSION}-${SPARK_VERSION}.jar"; \
    fetch "$maven/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar" \
          "spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar"; \
    fetch "$maven/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar" \
          "spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar"; \
    fetch "$maven/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
          "kafka-clients-${KAFKA_CLIENTS_VERSION}.jar"; \
    fetch "$maven/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar" \
          "commons-pool2-${COMMONS_POOL2_VERSION}.jar"; \
    chmod 644 /opt/spark/jars/*.jar

# Python 3.12, the project's version (pyproject.toml `requires-python`). The base image ships
# Ubuntu 22.04's Python 3.10, but the jobs import the same modules as the extractors, which
# use 3.11+ features (`datetime.UTC`, among others). A uv-managed 3.12 in its own virtual
# environment runs both the driver and the Python workers (PYSPARK_PYTHON).
#
# The jobs read the data contracts and rule files (pyyaml) and write platform_meta (psycopg),
# so those come along, pinned to the versions in uv.lock. pandas and pyarrow run the
# single-node side of the Pandas-vs-Spark benchmark (benchmarks/, spec §7.5) in this same
# image, so both engines share one Python and one container runtime; pyarrow matches uv.lock.
COPY --from=ghcr.io/astral-sh/uv:0.13.14@sha256:c27ad011934a5ce853963fef628d402706dac38f6621bf9ccdae416e8fb225e8 \
    /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/python \
    UV_NO_CACHE=1
RUN set -eux; \
    uv python install 3.12; \
    uv venv --python 3.12 /opt/edl-venv; \
    uv pip install --python /opt/edl-venv/bin/python \
        "psycopg[binary]==3.3.10" "pyyaml==6.0.4" "python-dotenv==1.2.4" \
        "pandas==3.1.2" "pyarrow==26.0.1" "httpx==0.29.0"; \
    /opt/edl-venv/bin/python -c "import sys; assert sys.version_info[:2] == (3, 12), sys.version"
ENV PYSPARK_PYTHON=/opt/edl-venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/edl-venv/bin/python

COPY edl-spark-submit /usr/local/bin/edl-spark-submit
RUN chmod 755 /usr/local/bin/edl-spark-submit

USER spark

ENTRYPOINT ["/usr/local/bin/edl-spark-submit"]
