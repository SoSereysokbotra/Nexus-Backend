# Architecture decision records

Each accepted decision gets its own file in this folder. Proposed decisions are listed in §16 of the [technical specification](../architecture/technical-specification.md) until they are accepted.

**Format:** Context → Decision → Consequences → Verification → Alternatives.

**Statuses:**
- **Proposed:** in the spec, awaiting review.
- **Accepted:** approved; has its own file here.
- **Superseded by ADR-NNN:** replaced by a later decision. The file is kept for history.

| ADR | Title | Status |
|---|---|---|
| 001 | Monorepo for all components | Proposed |
| [002](ADR-002-object-storage.md) | Object storage: SeaweedFS active (MinIO unavailable), S3 API only | **Accepted** (2026-12-11; amended 2026-12-11, fallback triggered) |
| [003](ADR-003-table-formats.md) | Table formats per layer, with append-only Iceberg for CDC Bronze | **Accepted** (2026-12-11) |
| 004 | Medallion architecture | Proposed |
| 005 | One ingestion path per source table at a time | Proposed |
| 006 | Deterministic `batch_id` and `_record_id` | Proposed |
| 007 | Order by source version, never arrival time | Proposed |
| 008 | Debezium JSON converter without Schema Registry in M4 | Proposed |
| 009 | Custom YAML-driven DQ rules in PySpark | Proposed |
| [010](ADR-010-trino-and-hive-metastore.md) | Trino first, HiveServer2 in M7; Hive Metastore 3.1.3 as the shared Iceberg catalog | **Accepted** (2026-12-14) |
| 011 | Soft deletes in batch-ingested sources | Proposed |
| [012](ADR-012-streaming-as-supervised-service.md) | Streaming job as a long-lived service, not an Airflow task | **Accepted** (2026-12-17) |
| 013 | UTC, `DECIMAL(12,2)`, single currency | Proposed |
| [014](ADR-014-airflow-localexecutor.md) | Airflow LocalExecutor in dev | **Accepted** (2026-12-17) |
| 015 | Python extractors land Bronze with pyarrow | Proposed |
| 016 | Hybrid data strategy (synthetic generator + public-data calibration) | Proposed |
| 017 | External file ingestion through a landing zone | Proposed |
| 018 | Spring Boot application layer (required); pipelines stay Python and SQL | Proposed |
| 019 | Two write paths into sources (API and legacy import) | Proposed |
| 020 | Transactional outbox for policy events; table CDC for payments | Proposed |
| 021 | Claims ingested through a paginated, rate-limited API | Proposed |
| 022 | `data-api-service` serves Gold and backs the dashboard | Proposed |
| [023](ADR-023-java-21-maven.md) | Java 21 LTS and Maven | **Accepted** (2026-12-11) |
| [024](ADR-024-bucket-per-layer.md) | One bucket per layer, with bucket-scoped permissions | **Accepted** (2026-12-11) |
| [025](ADR-025-cdc-comparison.md) | Table CDC for payments and transactional outbox for policy events (M4 comparison) | **Accepted** (2026-12-16) |
| [026](ADR-026-nifi-comparison.md) | Keep Python for batch ingestion; NiFi stays a proof of concept | **Accepted** (2026-12-17) |
| [027](ADR-027-hadoop-and-hive-on-the-laptop.md) | Hadoop 3.4.2 HDFS and YARN, HiveServer2 3.1.3 with the Iceberg 1.6.1 Hive runtime, on the laptop; Azure and the 50M benchmark postponed | **Accepted** (2026-12-23) |
