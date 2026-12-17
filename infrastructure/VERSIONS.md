# Pinned versions

Every container image and toolchain version the platform depends on (spec §15.1, §15.4.4).
Update this file **in the same commit** as any version change, and record why.

## Container images

| Component | Image | Tag | Digest | Pinned on | Notes |
|---|---|---|---|---|---|
| Object storage (active backend, ADR-002) | `chrislusf/seaweedfs` | `4.57` | `sha256:ac75168c58bd25cb9a01ae7e41647373c53a20894ed5696f3aa2d17f12a29e6f` | 2026-12-11 | Replaces MinIO (no pullable community image; ADR-002 amendment). Measured idle RSS ≈ 129 MiB with 5 empty buckets. |
| Source databases: customer, policy, payment (§15.4.5) | `postgres` | `17-alpine` (17.12) | `sha256:69bacad2d537e24ac7f3e54cf875c3f0c2e8a985a40db3f63d27ab777748cd67` | 2026-12-11 | Same image for all three. Measured idle ≈ 31–37 MiB each. |
| Platform metadata database (§3.2, §5.1) | `postgres` | `17-alpine` (17.12) | `sha256:69bacad2d537e24ac7f3e54cf875c3f0c2e8a985a40db3f63d27ab777748cd67` | 2026-12-12 | `platform_meta` (watermarks, batch runs, DQ results), in the `lake` profile (§15.2). Same image and role layout (`platform_owner`, `platform_app`, `platform_extract`). Schema applied by `ingestion.metadata`, not Flyway. |
| Iceberg catalog: Hive Metastore (§15.4.2, ADR-010) | `eclipse-temurin` (base of `edl/hive-metastore:dev`) | `8-jre-jammy` | `sha256:06a8d63a1eadcea9d40af631e1a1ae98a89610d1c077f768f80a39fd37a9db12` | 2026-12-14 | **Hive 3.1.3**, not 4.x: Iceberg's Hive client calls the Thrift method `get_table`, which Hive 4 removed (HIVE-26537). Apache binary tarball, checked against Apache's SHA-256 `0c9b6a63…54bb16`; the download host is a build argument (`HIVE_MIRROR`) because archive.apache.org is slow. **Hadoop 3.1.0** jars from Maven Central (common, auth, annotations, hdfs-client, mapreduce-client-core, aws) plus the runtime dependencies Hive does not ship (woodstox-core 5.0.3, stax2-api 3.1.4, commons-configuration2 2.1.1, re2j 1.1, htrace-core4 4.1.0, commons-beanutils 1.9.3, commons-collections 3.2.2, slf4j-api 1.7.25); **aws-java-sdk-bundle 1.11.271**; PostgreSQL JDBC 42.7.8 replaces the bundled 9.4.1208, which cannot do SCRAM. All SHA-1/SHA-256 checked. Measured ≈ 150–215 MiB of a 1 GiB limit. |
| Iceberg catalog database (§15.4.2) | `postgres` | `17-alpine` (17.12) | `sha256:69bacad2d537e24ac7f3e54cf875c3f0c2e8a985a40db3f63d27ab777748cd67` | 2026-12-14 | `metastore_db`, owned by `hive`; table metadata only. 256 MiB limit like the other Postgres containers (the default `shared_buffers` alone is 128 MB). Measured ≈ 55–100 MiB. |
| Spark (§15.4.2, §15.4.4) | `apache/spark` (base of `edl/spark:dev`) | `4.1.4-scala2.13-java21-python3-ubuntu` | `sha256:847f91f8bb2f28d632064dfe632d423020f8fd60b27c7704c0e5bf5b0c6432c7` | 2026-12-14 | Adds hadoop-aws 3.4.2 (the Hadoop Spark bundles), AWS SDK v2 bundle 2.29.52, iceberg-spark-runtime-4.1_2.13 1.12.0, spark-hadoop-cloud_2.13 4.1.4 (the S3A committer; without it every SQL write fails), plus M4 streaming jars (`spark-sql-kafka-0-10_2.13` 4.1.4, `spark-token-provider-kafka-0-10_2.13` 4.1.4, `kafka-clients` 3.9.1, `commons-pool2` 2.12.1), each SHA-1 checked. **Python 3.12** for driver and workers, installed by uv 0.13.14, replaces the image's 3.10 (the project's modules need 3.11+); psycopg 3.3.10, pyyaml 6.0.4 and python-dotenv 1.2.4 as in `uv.lock`; pandas 3.1.2 and pyarrow 26.0.1 for the Pandas side of the M3 benchmark. M3: one image for a standalone master (512 MiB limit, ≈ 250 MiB idle), one worker (2 cores and 2 GB for executors, 2.5 GiB limit) and the job client (1.5 GiB); plain Parquet uses the S3A magic committer. |
| SQL engine: Trino (§15.2, ADR-010) | `trinodb/trino` | `484` | `sha256:0d22d9d4333a49dbb3194118d9a14e6726ed90f7eb76afdfe883df90a8b6ece1` | 2026-12-14 | Multi-arch index digest. Iceberg connector over the Hive Metastore 3.1.3, native S3 file system with the read-only Trino key pair, `iceberg.security=read_only`. 1.5 GiB limit; measured ≈ 960 MiB after the first queries. |
| uv, for the Spark image's Python (§15.4.4) | `ghcr.io/astral-sh/uv` | `0.13.14` | `sha256:c27ad011934a5ce853963fef628d402706dac38f6621bf9ccdae416e8fb225e8` | 2026-12-14 | Only the `uv` binary is copied into the Spark image. Same minor line as the host toolchain. |
| Source database: claims (§15.4.5) | `mongo` | `8.0` (8.0.40) | `sha256:a41c17abd625b1417858c7c316906cf295f219a8d2fa19340b96be04b3233908` | 2026-12-11 | WiredTiger cache capped at 0.25 GB. Measured idle ≈ 200 MiB. |
| Kafka broker & controller, KRaft (§5.2, §15.2) | `apache/kafka` | `3.9.1` | `sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed` | 2026-12-15 | Single-node combined KRaft broker/controller (no ZooKeeper). Matches Spark 4.1.4's `kafka-clients` 3.9.1 and Debezium 3.1. 768 MiB container limit (`-Xms256m -Xmx512m` heap). |
| Kafka Connect + Debezium (§5.2, §15.2) | `quay.io/debezium/connect` | `3.1.3.Final` | `sha256:744082a865f582295ce304e0ad36643210ca5d34dae5b388de5c30fdde991fc8` | 2026-12-15 | Includes PostgreSQL `pgoutput` connector and Outbox `EventRouter` SMT. 768 MiB container limit (`-Xms256m -Xmx512m` heap). |
| Orchestration: Airflow (§9, §15.2) | `apache/airflow` (base of `edl/airflow:dev`) | `3.4.1` | `sha256:027275fd9c9e4a646b4a91e1b2a0cf4cf3bf04b3c6a7f22e7894f1d04ede55f7` | 2026-12-16 | Multi-arch index digest. Airflow 3.4.1 on Python 3.13.18; one `airflow standalone` container (api-server, scheduler, dag-processor, triggerer) with the LocalExecutor. The official image already carries boto3, PyYAML, python-dotenv, httpx, psycopg, pyarrow and the standard provider; the custom image adds pymongo 4.20.3, pytest 9.2.0 and trino 0.341.0. 1.5 GiB limit; measured idle ≈ 560 MiB. |
| Orchestration: Docker CLI + Compose plugin (inside the Airflow image) | `docker@sha256:7033d6e9290fd5ef08d3844decb87257ec87670a62865d5be57f8fa10bbb3a08` (`docker:cli`) | 29.10.2 / Compose v5.8.1 | `sha256:7033d6e9290fd5ef08d3844decb87257ec87670a62865d5be57f8fa10bbb3a08` | 2026-12-16 | Copied into `edl/airflow:dev` so DAG tasks can `docker compose exec -T spark-runner ...` over the mounted Docker socket. |
| NiFi, proof of concept only (§5.4, ADR-026) | `apache/nifi` | `2.13.0` | `sha256:bc4f695c6ae29c51b68062a16463fb4f6c93ccac8609e774d5097af0be034672` | 2026-12-16 | Started on its own with `infrastructure/compose/nifi.yml`; not part of any profile. 768 MiB heap, 1.5 GiB limit; measured 946 MiB after the comparison. |
| Java service build stage (§15.4.4) | `eclipse-temurin` | `21-jdk-noble` (21.0.13.1) | `sha256:43151467884a80872f6b3683c08969a8d07188ce3d0c357da52bb7e931c350c1` | 2026-12-11 | Pinned in `infrastructure/docker/java-service/Dockerfile`. Same JDK build as the host toolchain. Installs `unzip`, which mvnw needs to fetch the checksummed `.zip`. |
| Java service runtime (§15.4.4) | `eclipse-temurin` | `21-jre-noble` (21.0.13.1) | `sha256:d8c4be3c3bfbb003cf84ce7ad32dd73533cee8f21bd8a0a1f9a38eaddcdfd443` | 2026-12-11 | All four services; runs as uid 10001. Measured after a smoke test, 384 MiB limit: customer ≈ 258, policy ≈ 284, payment ≈ 292, claims ≈ 210 MiB. |

## Host toolchain (developer machine)

| Tool | Version | Notes |
|---|---|---|
| Python | 3.12 (via `uv`, pinned in `.python-version`) | Must match what the chosen Spark version supports (§15.1) |
| uv | 0.13.x | Runs scripts and manages the Python environment |
| JDK | Eclipse Temurin 21.0.13.1+2 (LTS) | ADR-023; installed as `jdk-21.0.13.10002-hotspot`. The enforcer in `services/pom.xml` rejects any other JDK. Pinned 2026-12-11. |

## Java build (`services/`, §15.4.3)

| Component | Version | Pinned in | Notes |
|---|---|---|---|
| Maven (Maven Wrapper) | 3.9.16 | `services/.mvn/wrapper/maven-wrapper.properties` | `only-script` wrapper, distribution SHA-256 pinned; no global Maven install needed. |
| Spring Boot | 4.1.3 | `services/pom.xml` | Moved from 3.5.16 on 2026-12-11: open-source support for 3.5 ended 2026-06-30. 4.1 is supported until 2027-07-31. Chose 4.1 over 4.2.0, released 2026-11-30, for maturity. Brings Spring Framework 7, Spring Security 7, Jackson 3 and JUnit 6. ADR-023 and §15.4.3 do not pin a Boot line. |
| springdoc-openapi | 3.1.1 | `services/pom.xml` | 3.x line for Spring Boot 4; 3.1.1 is built against Spring Boot 4.1.0. (3.2.x targets Boot 4.2.) |
| Testcontainers | 2.0.5 | `services/pom.xml` | BOM imported into `dependencyManagement` at the version Spring Boot 4.1.3 manages (`testcontainers.version` is inherited, not overridden). 2.x renamed the modules, e.g. `testcontainers-postgresql`. |
| JaCoCo | 0.8.16 | `services/pom.xml` | Coverage report plus the ≥ 70% line check on domain/service packages (§14). |
| Trino JDBC driver | 484 | `services/data-api-service/pom.xml` | Matches the Trino server (`trinodb/trino:484`); keep the two in step. Added in M6 for `data-api-service`. |
| Caffeine | 3.2.4 | managed by Spring Boot 4.1.3 | The Data API's answer cache (§7.6). |
| SnakeYAML | 2.6 | managed by Spring Boot 4.1.3 | The Data API reads each DQ rule's check type from `data-quality/rules`. |
