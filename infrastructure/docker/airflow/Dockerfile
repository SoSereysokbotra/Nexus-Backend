# Airflow for the orchestration profile (spec §9, §15.2; M5).
#
# The official Airflow 3 image already carries the standard provider (BashOperator,
# PythonOperator), Amazon/boto3, psycopg, pyarrow, PyYAML, python-dotenv and httpx.
# Two additions are needed:
#  - pymongo, for the MongoDB extractor path (CLAIMS_SOURCE=mongo);
#  - pytest and trino, for the publish_gold reconciliation task (the suite in
#    tests/integration/gold reads Gold through Trino and the sources directly);
#  - the Docker CLI and Compose plugin, so DAG tasks can exec Spark jobs in the
#    long-lived `spark-runner` container (the repository is mounted read-only at /opt/edl).
#
# Pinned by tag AND digest; record changes in infrastructure/VERSIONS.md.

FROM apache/airflow:3.4.1@sha256:027275fd9c9e4a646b4a91e1b2a0cf4cf3bf04b3c6a7f22e7894f1d04ede55f7

# Docker CLI + Compose plugin, copied from the pinned docker:cli image.
FROM docker@sha256:7033d6e9290fd5ef08d3844decb87257ec87670a62865d5be57f8fa10bbb3a08 AS dockercli

FROM apache/airflow:3.4.1@sha256:027275fd9c9e4a646b4a91e1b2a0cf4cf3bf04b3c6a7f22e7894f1d04ede55f7

USER root
COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=dockercli /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
RUN chmod 755 /usr/local/bin/docker /usr/local/libexec/docker/cli-plugins/docker-compose

USER airflow
RUN pip install --no-cache-dir \
    "pymongo==4.20.3" \
    "pytest==9.2.0" \
    "trino==0.341.0"

WORKDIR /opt/airflow
