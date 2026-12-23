# Nexus Insurance — Enterprise Data Lake Platform
## Technical Specification

| | |
|---|---|
| **Status** | Draft v0.28, for review |
| **Date** | 2026-12-23 |
| **Changes in v0.2** | Hybrid data strategy: synthetic generator plus optional public datasets (Kaggle or open data) for calibration and seeding (§4.6, ADR-016). External file-based source added (§5.5, ADR-017). Q4 decided. |
| **Changes in v0.3** | **Spring Boot application layer (required).** The four source systems become Spring Boot services that own their databases (§4.7). Claims are ingested through a paginated, rate-limited Claims API (§5.1). `policy-service` publishes domain events with the transactional outbox pattern (§5.2). A new `data-api-service` serves Gold data and backs the management dashboard (§7.6). The generator becomes a traffic simulator with a separate "legacy import" path (§4.6.8). ADR-018 to ADR-022. Q2 and Q9 decided; Q13 added. |
| **Changes in v0.4** | **Decisions approved:** Q1: MinIO by default, SeaweedFS as fallback, S3 API only (ADR-002 **Accepted**). Q3: CDC Bronze tables are append-only Apache Iceberg (ADR-003 **Accepted**, amended). Q13: Java 21 LTS with Maven (ADR-023 **Accepted**). New §15.4 configuration plans covering storage, Spark/Iceberg and the Maven build. ADR files created in `docs/decisions/`. Q14 (bucket layout) raised by the storage decision. |
| **Changes in v0.5** | **Q14 decided: one bucket per layer** (`landing`, `bronze`, `silver`, `gold`, `platform`) with bucket-scoped permissions generated from a single access matrix (ADR-024 **Accepted**). Updated: §6.1 layout and access matrix, all storage paths (§5.1, §5.2, §5.5, §6.5), §13, §15.4.1–15.4.2 (bucket variables, Iceberg namespace locations). No open question now blocks Milestone 1. |
| **Changes in v0.6** | **ADR-002 fallback triggered:** the MinIO community image is no longer available, so **SeaweedFS (`chrislusf/seaweedfs:4.57`, digest-pinned) is the active backend**. MinIO is recorded as unavailable, and no standby backend is maintained (Garage is the recorded candidate if SeaweedFS ever hits a trigger). Updated: §3.2, §6.1, §13, §14 CI, §15.3, §15.4.1, §15.4.4, §16, §17 Q1, §18 M1/M4 criteria; ADR-002 amended; ADR-024 wording changed to "active backend". |
| **Changes in v0.7** | **Recorded from the M1 service build.** Precise lifecycle rules and error codes for the four services, where §4.3–§4.5 left them open (§4.7.1); `GET` by id on every service; `POST /v1/policies/{id}/expire`. Timestamp precision of service responses (§4.1). Service ports and the `apps` profile (new §15.4.6); measured service memory (§15.2, §15.4.4). Test stack is JUnit 6 under Spring Boot 4 (§4.7). |
| **Changes in v0.8** | **Recorded from the M1 generator build.** Generator modes as built, with measured sizes and `inject-defects` as a later legacy batch import (§4.6.2). The as-of date is part of the determinism key; duplicate deliveries are injected by extraction tests, not into the sources (§4.6.6). Realism checks skip, rather than pass, when the sample is too small to judge (§4.6.7). Legacy-path credentials, identity reservation and timestamps (§4.6.8, §13). The generator runs on the host, not in compose (§15.2). |
| **Changes in v0.9** | **Recorded from the M1 extractor build.** Batch extraction as built (§5.1): exact `batch_id` input format, window end taken from the source's clock, first window from 1970-01-01, the watermark only advances over a contiguous window (a replay never moves it), `_ingested_at` and `ingest_date` fixed by a batch's first attempt, the `batch_runs` manifest as the authority on what a batch contains, retries within the same batch. Batch `_source_version` is an integer (§5.3). Bronze column types and nullability (§6.3). Contract file format and integer contract versions (§11.1). `platform_meta` tables and roles (§5.1); it runs in the `lake` profile (§15.2). |
| **Changes in v0.10** | **Recorded from the M1 CI build.** CI as built (§14): three jobs, the ingestion coverage gate in the integration job (unit tests alone cannot cover the I/O modules), and the repository checks as scripts. Committed OpenAPI specs live at `contracts/<source>/<service>-v1.yaml` (§4.7, §15.4.3). ruff and lenient mypy settings (§14). |
| **Changes in v0.11** | **Recorded from the M1 public-data build, which answers Q11.** Two calibration datasets, both with a reuse licence and a stated origin, and what each one fits (§4.6.3). `calibrate` as built, with its two fit kinds, its manifest-driven provenance and its rule for an age band the data does not cover (§4.6.2–§4.6.3). `docs/data-sources.md` records licences, checksums and the realism result per profile. |
| **Changes in v0.13** | **Claims now come through the API.** The extraction API is built (§4.5): keyset paging on `(updated_at, claim_id)`, an opaque cursor, `asOf`, the `extractor` key and a 10 requests/s limiter. §5.1 records the Python extractor's side: page size, window end from `updatedAt`, 429 and 5xx behaviour, resumable paging through `batch_runs.cursor`, and byte-identical `_raw_document` with the direct read. |
| **Changes in v0.12** | **Recorded from the M2 external-ingestion build.** `kind: file` as a third contract kind, with no watermark and a logical primary key (§5.5, §11.1). The file job's rules: CSV only, exact header, identity by content checksum, whole-file validation with stable rejection codes, a `.reason.json` sidecar, and no watermark movement (§5.5). `_source_file` and `_file_checksum` as the two extra Bronze columns of a file source. |
| **Changes in v0.14** | **Recorded from the M2 catalog and Silver build.** The Iceberg catalog is **Hive Metastore 3.1.3**, not 4.x: Iceberg's Hive client calls `get_table`, which Hive 4 removed (§15.4.2). The metastore holds an S3A key pair of its own (the maintenance component's), because it creates namespace directories itself. The Spark image as built: `spark-hadoop-cloud` for the S3A committer, Python 3.12 for driver and workers, the directory committer staging on local disk (§15.4.2). Silver as built (§7.2, §7.3): `silver.country_region`, runs and loaded batches tracked in `silver_runs` and `silver_batches`, one run id per attempt, rule counts taken before anything is written. Counted DQ checks take a `where` scope and never count a null key as a duplicate (§8.1). Measured catalog memory (§15.2). |
| **Changes in v0.15** | **`gold.monthly_revenue_v2`: refunds are taken off once.** Silver holds a payment's current status, so a refunded payment is no longer `COMPLETED`; v1 read Q2 literally, left it out of gross and then subtracted it again. Q2 is restated for a current-state table and answered by v2; v1 stays published, unchanged, as §7.4 requires (§2.1, §7.4, §7.6). |
| **Changes in v0.16** | **M2 acceptance checked against the running stack** (§18 M2): seven criteria met, one open, each with its evidence, on a lake rebuilt from a fresh seed. The generator now injects age defects that CUS-003 catches exactly (§4.6.6). |
| **Changes in v0.17** | **Decisions for M3.** ADR-010 **Accepted**: Trino is the first SQL engine and the Hive Metastore the shared Iceberg catalog. Q7 decided: the benchmark runs at 1M and 10M payments on the laptop, 50M on a cloud VM in M7. New §7.4.1 defines every Gold column the M3 datasets publish. The M3 reconciliation compares Gold with the sources minus the records DQ excluded (§18). |
| **Changes in v0.18** | **M3 as built.** The Spark cluster runs as a standalone master and one worker, the driver in the job's client container; plain Parquet writes use the S3A **magic committer**, because the directory committer kept its record on one machine's disk (§15.4.2). Gold lookups use every Silver row, deleted or not; only counted entities leave deleted records out (§7.4.1). Measured memory of the cluster and Trino, and the Docker VM of the reference laptop (§15.2). M3 acceptance checked: reconciliation, benchmark and optimization, each with its evidence (§18). |
| **Changes in v0.19** | **M4 as built.** Kafka (KRaft) + Kafka Connect 3.1.3 with Debezium `payments-cdc` (`pgoutput`, 3 partitions) and `policy-outbox` (Outbox Event Router); `stream_payments_cdc` and `stream_policy_events` append to append-only Iceberg Bronze with the `edl.stream-query` / `edl.stream-id` / `edl.stream-epoch` check and merge into Silver; DLQ and quarantine; payments cut over from batch versions with `cutover_payments.py`; nightly compaction and whole-day retention in `maintenance.py`. Two fixes found by the streaming checks: DQ rule counts on an empty micro-batch are 0, and quarantine rows are materialized before the `MERGE` so Spark 4 can plan its source. Live M4 measurements on SeaweedFS: 1,000 payment updates p95 54.6 s to Silver; 25 policy changes → 25 events p95 35.5 s; rollback produced none; killed `policy-service` after commit still delivered; live Bronze compacted to 1 file per day. ADR-025 compares the two CDC styles with these observations. |
| **Changes in v0.20** | **M5 as built.** Airflow 3.4.1 with the LocalExecutor runs nine DAGs; Spark jobs run one at a time across DAGs through a pool (§9.3). `policy_performance` ignores everything dated after `as_of_date` (§7.4.1). The Hive Metastore expires the table lock of a crashed job (§15.4.2). NiFi compared with Python for claims (§5.4). ADR-012, ADR-014 and ADR-026 **Accepted**. M5 acceptance checked, with evidence (§18). |
| **Changes in v0.21** | **M6 starts.** The management dashboard is built first, on sample data, in its own repository, `Nexus-Data-Platform-Frontend` (§12.5). Its Data API contract becomes the original, as `contracts/data-api/data-api-v1.yaml` (§7.6). Q8 decided: alerts show in Alertmanager's UI first; a chat webhook is optional. Q5 and Q6 decided: no policy CDC and no SCD2 in M6. The NiFi comparison ADR of M6 was delivered in M5 (ADR-026). |
| **Changes in v0.22** | **Data API as built (M6, step 1).** `data-api-service` serves the eleven endpoints of `contracts/data-api/data-api-v1.yaml` (now 1.1.0: optional `email`, `policyType` and `supersededBy`; `ClaimType` becomes an open code, as the Claims service defines it, because real claims use types the draft list did not have); §7.6 "As built" records how. Roles are `analyst` and `support_agent`; the draft's `platform` role is dropped, because the dashboard reads with the analyst key (§13). Every Gold publish, blocked or failed run is recorded in `platform_meta.gold_publishes` (§7.4). New Gold dataset `gold.claim_outcomes`, one row per claim, so the API can total claims correctly across `claims_analytics` rows; `gold.payment_delinquency` gains a last column, `policy_type` (§7.4). Trino gets file-based access control with two users for the API (§13). |
| **Changes in v0.23** | **The dashboard reads the real Data API.** Every page was checked against Trino; the numbers match to the cent. Three fixes came out of it (§7.6): Kafka Connect is read in the background, never in a request; a query to a stopped Trino gives up after 4 s instead of 30, and the service's DNS rejects a stopped service's name in 1 s instead of 7; the service warms Trino whenever it becomes available, so the dashboard's first visit stays under its 8-second limit. |
| **Changes in v0.24** | **Alerts as built (M6, step 2).** Prometheus loads the rules from `infrastructure/monitoring/prometheus/rules/edl-alerts.yml`; all rules are unit-tested with `promtool test rules`. Thresholds as built: `SourceServiceDown` 5 min (not 2 min; startup on the 6 GiB laptop can take longer); `PipelineStale` by schedule class (hourly 2 h, external 30 min, daily 48 h) only while Airflow's heartbeat counter moves; `ConsumerLagHigh` from `edl_stream_lag_events` (Spark streams have no Kafka consumer group); `StreamingStalled` guarded by Kafka up; `DQErrorRateHigh` uses the new `severity` label on `edl_dq_records_last_run`; new `DataApiDown` alert (down now, up within 12 h). §12.2 lists the gaps that have no metric yet: `StorageHigh`, `OrphansAging`, `DataApiLatencyHigh` (no histogram buckets) and readiness-down detection. |
| **Changes in v0.25** | **Dashboards as built (M6, step 3).** Seven provisioned dashboards (`01-platform-overview` … `07-applications`) in folder EDL, datasource uid `prometheus`, with template variables `$pipeline`, `$entity`, `$stream`, `$service`. Platform overview shows firing alerts from `ALERTS{alertstate="firing"}` and up / total targets by job (not a percent: off profiles are expected). Pushgateway freshness: ages are always shown; stream lag, average latency and events in last batch are shown only while `time() − edl_stream_last_progress_timestamp < 300`, while last-progress age is not guarded. Latency is average (`sum / count`) and max, not p95. DQ error rejection rate uses the same formula and 2 h guard as `DQErrorRateHigh`; 5xx share and heap use the same formulas as their alerts. Spark has one duration panel for all stages. `scripts/check_dashboards.py` validates the JSON, datasource and runs every panel PromQL query against Prometheus. Gaps: no container CPU/memory (no cAdvisor/node-exporter), no p95 (no histogram buckets), no Spark internal metrics (no scrape target), no Airflow DAG/task panels (only heartbeat verified), no object-storage capacity or orphan-age metrics (§12.2 gaps), no readiness-DOWN metric (only scrape `up`). |
| **Changes in v0.26** | **Superset added to M6 (owner decision of 2026-12-18; details 2026-12-20).** Apache Superset was already in the users table and the architecture diagram, but no milestone built it. It becomes a small M6 step after monitoring, so the owner can practise BI on the real Gold data (a cloud tool such as Looker Studio cannot reach the laptop's Trino). Decisions: own `bi` profile; Superset reads **Gold only**, through a new Trino user `superset` in `rules.json`; two logins, `admin` and a read-only `analyst`; one example dashboard kept in Git and imported at start. See M6 tasks and §15.2. |
| **Changes in v0.27** | **M7 on the laptop (ADR-027, accepted 2026-12-23).** The owner postponed the Azure deployment and the 50M benchmark (2026-12-22). New profiles `hadoop` (HDFS and YARN 3.4.2, and a second metastore for the HDFS lake) and `hive` (HiveServer2 3.1.3 with the Iceberg 1.6.1 Hive runtime) (§15.2). `LAKE_ROOT_SILVER`, `LAKE_ROOT_GOLD` and `LAKE_ROOT_PLATFORM` move a layer; `SPARK_MASTER=yarn` runs a job on YARN. Spark commits every table with `iceberg.engine.hive.enabled`. `scripts/run_hdfs.py` builds Silver and Gold on both stores and compares them; the E2E suite compares Hive with Trino (§14). M7 criteria 1 and 2 met (§18). |
| **Changes in v0.28** | **M6 is done.** The last open criterion, coverage and a green E2E suite, passed on GitHub on 2026-12-23 (§18). |
| **Source** | [project.md](../../project.md) |
| **Scope** | Requirements, components, data contracts, architecture decisions and milestone acceptance criteria. No implementation yet. |

> **How to review this document.** Each section ends in decisions you can accept or change. Section 17 lists the **open questions** that block Milestone 1. Section 16 lists the **architecture decisions** with a status of *Proposed*. Mark each one Accept, Change or Reject.

---

## Table of contents

1. [Purpose and scope](#1-purpose-and-scope)
2. [Business context](#2-business-context)
3. [Architecture overview](#3-architecture-overview)
4. [Source systems and data contracts](#4-source-systems-and-data-contracts)
5. [Ingestion](#5-ingestion)
6. [Data lake storage](#6-data-lake-storage)
7. [Processing: Bronze → Silver → Gold](#7-processing-bronze--silver--gold)
8. [Data quality](#8-data-quality)
9. [Orchestration](#9-orchestration)
10. [Reliability, idempotency and failure handling](#10-reliability-idempotency-and-failure-handling)
11. [Schema evolution](#11-schema-evolution)
12. [Observability](#12-observability)
13. [Security](#13-security)
14. [Testing strategy](#14-testing-strategy)
15. [Environment, resources and repository](#15-environment-resources-and-repository)
16. [Architecture decision records](#16-architecture-decision-records)
17. [Open questions for review](#17-open-questions-for-review)
18. [Milestones and acceptance criteria](#18-milestones-and-acceptance-criteria)
19. [Glossary](#19-glossary)

---

## 1. Purpose and scope

### 1.1 Goal
Build a centralized data platform that brings together four independent operational systems of the fictional insurer **Nexus Insurance**. It makes their combined data available for analytics, using both batch and real-time (CDC) ingestion, a medallion data lake, distributed processing, orchestration and monitoring.

The project is a **portfolio piece**. Every capability it claims must be backed by evidence: tests, benchmarks, dashboards or runbooks.

### 1.2 In scope
- Four simulated source systems, each with its own database: 3 × PostgreSQL, 1 × MongoDB.
- A data generator that produces realistic records, ongoing changes and deliberately injected data defects. Its statistical behaviour can optionally be calibrated from public datasets (Kaggle or open data).
- Batch ingestion (Python; NiFi later) and CDC ingestion (Debezium → Kafka → Spark Structured Streaming).
- One external, file-based source: public reference data delivered through a landing zone.
- **A Spring Boot application layer at both ends of the platform:**
  - Four business services that produce the source data through REST APIs, each owning its own database.
  - A Data API service that serves Gold data to other applications and backs the management dashboard.
- A medallion lake (Bronze, Silver, Gold) on S3-compatible object storage, with Parquet and Apache Iceberg.
- PySpark batch and streaming transformations.
- A data quality framework with quarantine.
- Airflow orchestration with retries, backfill and recovery.
- SQL serving (Trino first, Hive later) and BI dashboards.
- Prometheus and Grafana monitoring and alerting.
- Unit, integration and end-to-end tests, plus CI.
- Documentation: architecture, data dictionary, runbooks and ADRs.
- Later phases: HDFS/YARN deployment and selected Azure deployment.

### 1.3 Out of scope
- Real customer data. All business records are synthetic, and real PII is never loaded. Public datasets are used only for statistical calibration, optional seeding and reference data, and only after a licence and PII check (§13).
- Multi-currency accounting, tax or actuarial modelling.
- High availability of the local environment. Single-node Kafka and a single Spark worker are acceptable, and the documentation says so.
- Machine learning or predictive models.
- A customer-facing UI. The Spring Boot services expose APIs only. The management dashboard is for engineers (Section 12.5) and is capped at about 10% of effort.
- Full microservice concerns such as service discovery, an API gateway, distributed tracing across services and Kubernetes. The services are deliberately thin; the Data Engineering platform remains the focus.

### 1.4 Guiding principles
1. **Sources stay independent.** No cross-database foreign keys and no shared schema. Integration happens in the lake.
2. **Bronze is immutable and replayable.** Every downstream table can be rebuilt from Bronze.
3. **Every pipeline is idempotent.** Re-running any run, for any time window, gives the same result.
4. **Bad data is quarantined, never silently dropped.** Every rejected record has a recorded reason.
5. **Measured, not claimed.** Performance and freshness figures come from benchmarks, and each one records its hardware and configuration.
6. **Introduce technology progressively.** A component joins only in the milestone that needs it.

---

## 2. Business context

### 2.1 Business questions → Gold datasets

| # | Business question | Answered by | Key metric definition |
|---|---|---|---|
| Q1 | How many customers have active insurance policies? | `gold.customer_360`, `gold.policy_performance` | A customer is *active* if they have ≥ 1 policy with `status = 'ACTIVE'` and `start_date ≤ as_of_date ≤ end_date` |
| Q2 | How much money did the company receive this month? | `gold.monthly_revenue_v2` | Sum of `amount` for payments received in the UTC month of `payment_date` (`status` `COMPLETED` or `REFUNDED`), minus the refunded ones among them. The source records no refund time, so a refund counts in the month its payment was received |
| Q3 | Which types of insurance generate the most claims? | `gold.claims_analytics` | Claim count and claim amount by `policy_type` and month of `filed_at` |
| Q4 | How long does it take to process a claim? | `gold.claims_analytics` | `processing_days = closed_at − filed_at`, where `closed_at` is the first time the claim reached `APPROVED`, `REJECTED` or `PAID`. Reported as average, p50 and p90 |
| Q5 | Which customers have overdue payments? | `gold.payment_delinquency` | A payment is *overdue* if `status IN ('PENDING','FAILED')` and `due_date < as_of_date`. Grouped into buckets of 1–30, 31–60, 61–90 and 90+ days |

These definitions are the **contract with the business**. Changing one requires a version bump of the Gold dataset (Section 7.4).

### 2.2 Users

| Persona | Needs | Interface |
|---|---|---|
| Business analyst | Trusted, documented Gold tables | Trino SQL, Superset |
| Data engineer (you) | Pipeline status, failures, data quality, lineage | Airflow UI, Grafana, Spark UI, management dashboard |
| Downstream application (e.g. a call-centre app) | Fast lookup of trusted customer data | `data-api-service` REST API |
| Interviewer / reviewer | A live end-to-end demonstration with evidence | Demo script (`docs/runbooks/demo.md`) |

---

## 3. Architecture overview

### 3.1 Target architecture

```mermaid
flowchart LR
  subgraph SRC["1. Source systems (independent)"]
    subgraph APPS["Spring Boot business services"]
      CSVC[customer-service]
      PSVC[policy-service]
      PAYSVC[payment-service]
      CLSVC[claims-service<br/>Claims API]
    end
    CRM[(Customer DB<br/>PostgreSQL)]
    POL[(Policy DB<br/>PostgreSQL + outbox)]
    PAY[(Payment DB<br/>PostgreSQL)]
    CLM[(Claims DB<br/>MongoDB)]
    GEN[[Data generator / simulator]]
    PUB[/Public datasets<br/>Kaggle, open data/]
    LZ[(Landing zone<br/>external files)]
  end

  subgraph ING["2. Ingestion"]
    PYB[Python batch extractors]
    NIFI[Apache NiFi<br/>Phase 2 POC]
    DBZ[Debezium<br/>Kafka Connect]
    KAF[(Apache Kafka<br/>KRaft)]
  end

  subgraph LAKE["3. Data lake (S3-compatible object storage)"]
    BR[Bronze<br/>raw, append-only]
    SI[Silver<br/>clean, current-state + quarantine]
    GO[Gold<br/>business datasets]
  end

  subgraph PROC["4. Processing"]
    SPB[Spark batch]
    SPS[Spark Structured Streaming]
  end

  subgraph SERVE["5. Serving"]
    CAT[(Iceberg catalog<br/>Hive Metastore)]
    TRI[Trino / Hive]
    BI[Superset]
    DAPI[data-api-service<br/>Spring Boot]
    DOWN[Downstream apps /<br/>management dashboard]
  end

  subgraph OPS["6. Platform operations"]
    AF[Apache Airflow]
    META[(platform_meta<br/>PostgreSQL)]
    PROM[Prometheus]
    GRAF[Grafana]
  end

  PUB -. calibration profile / optional seed .-> GEN
  PUB -- reference files --> LZ
  GEN -- API traffic --> CSVC & PSVC & PAYSVC & CLSVC
  GEN -. legacy import / defects .-> CRM & POL & PAY & CLM
  CSVC --> CRM
  PSVC --> POL
  PAYSVC --> PAY
  CLSVC --> CLM
  CRM & POL --> PYB --> BR
  CLSVC -- paged Claims API --> PYB
  LZ --> PYB
  CLM -. Phase 2 .-> NIFI -.-> BR
  PAY -- table CDC --> DBZ
  POL -- outbox events --> DBZ
  DBZ --> KAF --> SPS --> BR
  SPS --> SI
  BR --> SPB --> SI --> SPB --> GO
  GO --> CAT --> TRI --> BI
  TRI --> DAPI --> DOWN
  META & PROM -.-> DAPI
  AF --> PYB & SPB
  PYB & SPB & SPS --> META
  PYB & SPB & SPS & KAF & DBZ --> PROM --> GRAF
```

### 3.2 Component responsibilities

| Component | Responsibility | Does **not** do | Introduced |
|---|---|---|---|
| Business services (Spring Boot): `customer-service`, `policy-service`, `payment-service`, `claims-service` | Own their database and schema (Flyway); expose REST APIs; enforce business rules and status lifecycles; `policy-service` writes outbox events; `claims-service` exposes the extraction API | Know about the lake, or about each other's databases | M1 (outbox M4, extraction API M2) |
| Data generator / traffic simulator | Bulk "legacy import" seed directly into the databases; continuous realistic traffic **through the service APIs**; defect injection through the legacy path; samples from a statistical profile | Write to the lake | M1 |
| Calibration tool (`generator calibrate`) | Fits a generator profile from a downloaded public dataset; records provenance and licence | Run at generator runtime, or commit raw public data | M1 (optional) |
| Python batch extractors | Incremental extraction from the Customer DB, Policy DB, Payment DB (until CDC replaces it in M4) and Claims DB; land raw data in Bronze; record batch metadata | Clean or transform data | M1 |
| File ingestion job | Picks up external files from the landing zone; validates them against a contract; lands them in Bronze; archives or rejects each file | Transform data | M2 |
| Object storage: SeaweedFS (active backend; MinIO unavailable since 2026-12-11); ADR-002 | Store all lake files, Iceberg data and metadata, and Spark checkpoints; accessed **only through the S3 API** | Act as the source of truth for metadata (the catalog does that) | M1 |
| `platform_meta` DB | Watermarks, batch runs, DQ results, dataset registry; also feeds the dashboard | Hold business data | M1 |
| Apache Spark (batch) | Bronze → Silver → Gold transformations, DQ checks, table maintenance | Extract from sources | M3 (M2 may use local PySpark) |
| Apache Iceberg | Table format for Silver and Gold: ACID `MERGE`, snapshots, schema evolution, time travel | — | M2 |
| Iceberg catalog (Hive Metastore) | Table metadata shared by Spark and Trino | — | M2/M3 |
| Debezium on Kafka Connect | Capture row changes from the Payment DB through logical replication and publish them to Kafka | Transform events | M4 |
| Apache Kafka | Durable, ordered (per key) event log for CDC events plus a dead-letter queue (DLQ) | Long-term storage (retention 7 days) | M4 |
| Spark Structured Streaming | Consume CDC events → Bronze (append) and Silver (upsert) | Build Gold aggregates | M4 |
| Apache Airflow | Schedule and coordinate batch pipelines, retries, backfills, health checks | Run the long-lived streaming job (ADR-012) | M5 |
| Trino | Distributed SQL over Iceberg Gold and Silver tables | — | M3 |
| `data-api-service` (Spring Boot) | Serves Gold datasets as secured REST endpoints (via Trino JDBC); backend of the management dashboard (`platform_meta`, Airflow REST API, Prometheus) | Transform data, or write to the lake | M6 |
| Hive (HiveServer2) | SQL serving on the Hadoop stack | — | M7 |
| Prometheus, Grafana, Alertmanager | Metrics collection, dashboards, alerts | — | M6 |
| Apache NiFi | Visual-flow ingestion proof of concept, compared against Python (Section 5.4) | Replace Python ingestion | M5/M6 |
| HDFS / YARN | Alternative storage and resource manager deployment | Run at the same time as the S3 object store on the laptop | M7 |

### 3.3 Ingestion ownership rule

Each source table has **exactly one ingestion path at a time** (ADR-005). This prevents batch and CDC from writing conflicting versions of the same record.

| Source table | M1–M3 | M4 onward |
|---|---|---|
| `crm.customers` | Python batch | Python batch |
| `policy.policies` | Python batch | Python batch (table state) |
| `policy.policy_events` (outbox) | — | **Debezium outbox CDC** (a separate entity: business events, not table rows) |
| `payments.payments` | Python batch | **Debezium CDC only**. The initial load comes from the Debezium snapshot. The batch extractor for payments is disabled. |
| `claims.claims` | M1: Python batch directly from MongoDB. **M2 onward: Python batch through the Claims API** (direct MongoDB access is then switched off) | Claims API (NiFi POC reads MongoDB directly into a separate, isolated path) |
| `external.<dataset>` (files) | File ingestion (from M2) | File ingestion |

---

## 4. Source systems and data contracts

### 4.1 General conventions (all sources)
- Each source system is a **Spring Boot service plus its own database** (§4.7). The service owns the schema through **Flyway migrations**. No other component changes the schema; the data platform only reads.
- Every timestamp is `TIMESTAMPTZ`, stored and processed in **UTC**. Services read the time from a clock at the store's precision (microseconds for PostgreSQL, milliseconds for MongoDB), so the time an API returns is exactly the time stored.
- Money is `NUMERIC(12,2)` / `DECIMAL(12,2)` in the single currency **USD** (ADR-013). Never use float.
- Every mutable table has `created_at` and `updated_at`. `updated_at` is maintained by a **database trigger**, not only by JPA, so rows written by the legacy import path (§4.6.8) also get it. It is the incremental-extraction watermark.
- Tables ingested by batch use **soft deletes** (`deleted_at`), because batch extraction cannot see hard deletes (ADR-011). The CDC-ingested Payment DB may hard-delete, because Debezium captures deletes.
- Cross-system references, such as `policies.customer_id`, are **logical only**, with no foreign key.
- Each contract is stored as a versioned YAML file in `contracts/<source>/<entity>.yaml`. The tables below are the human-readable form.

### 4.2 Customer Management System: `crm_db` (PostgreSQL)

**Table `public.customers`**

| Column | Type | Null | Notes |
|---|---|---|---|
| `customer_id` | `BIGINT` | no | PK, identity |
| `first_name` | `VARCHAR(100)` | no | |
| `last_name` | `VARCHAR(100)` | no | |
| `email` | `VARCHAR(255)` | yes | Not normalized at the source; mixed case and whitespace are possible |
| `phone` | `VARCHAR(30)` | yes | Free format |
| `date_of_birth` | `DATE` | yes | |
| `address_line` | `VARCHAR(255)` | yes | |
| `city` | `VARCHAR(100)` | yes | |
| `country_code` | `CHAR(2)` | yes | ISO 3166-1 alpha-2 |
| `registration_date` | `DATE` | no | |
| `created_at` | `TIMESTAMPTZ` | no | |
| `updated_at` | `TIMESTAMPTZ` | no | Indexed; watermark column |
| `deleted_at` | `TIMESTAMPTZ` | yes | Soft delete |

Update profile: low volume. Address and email changes happen occasionally.

Known source gap (deliberate, documented): the `customer-service` **v1** API checks only that `email` is non-blank and does not validate its format. This mirrors a common real-world legacy gap, and the data quality layer must catch the result (`CUS-002`). **`/v2/customers`** (built in M6) has the same endpoints and fields with strict validation: on create, and on patch when `email` is present, the email must match the `CUS-002` pattern `^[^@\s]+@[^@\s]+\.[^@\s]+$`. Spaces are rejected; upper case is stored as sent. The `400` problem+json has `errors.email` and never repeats the address. Rows that already have a bad email can still be read, patched on other fields and deleted. API versioning: §11.

### 4.3 Policy Management System: `policy_db` (PostgreSQL)

**Table `public.policies`**

| Column | Type | Null | Notes |
|---|---|---|---|
| `policy_id` | `BIGINT` | no | PK |
| `policy_number` | `VARCHAR(20)` | no | Unique business key, e.g. `POL-2026-000123` |
| `customer_id` | `BIGINT` | no | Logical reference to the CRM |
| `policy_type` | `VARCHAR(20)` | no | `AUTO`, `HOME`, `HEALTH`, `LIFE`, `TRAVEL` |
| `premium_amount` | `NUMERIC(12,2)` | no | Per billing period |
| `billing_frequency` | `VARCHAR(10)` | no | `MONTHLY`, `QUARTERLY`, `ANNUAL` |
| `start_date` | `DATE` | no | |
| `end_date` | `DATE` | no | |
| `status` | `VARCHAR(12)` | no | `PENDING`, `ACTIVE`, `LAPSED`, `CANCELLED`, `EXPIRED` |
| `created_at` / `updated_at` / `deleted_at` | `TIMESTAMPTZ` | | As in the CRM |

**Table `public.outbox`** (from M4): the transactional outbox (ADR-020).

| Column | Type | Null | Notes |
|---|---|---|---|
| `id` | `UUID` | no | PK; becomes the event's `event_id` |
| `aggregate_type` | `VARCHAR(50)` | no | `Policy`; routes the event to topic `nexus.policy.events` |
| `aggregate_id` | `VARCHAR(50)` | no | `policy_id`; becomes the Kafka message key, so events for one policy stay ordered |
| `event_type` | `VARCHAR(50)` | no | `PolicyCreated`, `PolicyActivated`, `PolicyLapsed`, `PolicyCancelled`, `PolicyExpired`, `PremiumChanged` |
| `event_version` | `INT` | no | Payload schema version (§11) |
| `payload` | `JSONB` | no | The business event, e.g. `{policyId, customerId, policyType, oldStatus, newStatus, effectiveDate}` |
| `occurred_at` | `TIMESTAMPTZ` | no | |

`policy-service` inserts the outbox row **in the same database transaction** as the policy change. Either both are committed or neither is, so no event is lost and no event is invented. Debezium reads outbox inserts from the WAL, so a scheduled job deletes outbox rows older than 24 h.

### 4.4 Payment Management System: `payment_db` (PostgreSQL, CDC-enabled)

**Table `public.payments`**: each row is one billed instalment and its settlement.

| Column | Type | Null | Notes |
|---|---|---|---|
| `payment_id` | `BIGINT` | no | PK; also the Kafka message key |
| `policy_id` | `BIGINT` | no | Logical reference |
| `customer_id` | `BIGINT` | no | Logical reference (denormalized at the source, as real billing systems often do) |
| `amount` | `NUMERIC(12,2)` | no | Always positive; refunds are shown by `status` |
| `currency` | `CHAR(3)` | no | `USD` |
| `due_date` | `DATE` | no | |
| `payment_date` | `TIMESTAMPTZ` | yes | Set when `COMPLETED` |
| `method` | `VARCHAR(20)` | yes | `CARD`, `BANK_TRANSFER`, `DIRECT_DEBIT` |
| `status` | `VARCHAR(12)` | no | `PENDING`, `COMPLETED`, `FAILED`, `REFUNDED` |
| `created_at` / `updated_at` | `TIMESTAMPTZ` | no | |

CDC prerequisites:
- `wal_level = logical`
- A dedicated replication user
- A publication covering `payments` only
- `REPLICA IDENTITY FULL` on `payments`, so update and delete events carry the full before-image

Update profile: the highest-volume table, with a continuous stream of inserts and `PENDING → COMPLETED/FAILED` transitions.

### 4.5 Claims Management System: `claims_db` (MongoDB)

**Collection `claims`**: semi-structured, nested documents.

```json
{
  "_id": "ObjectId(...)",
  "claim_id": "CLM-2026-004512",
  "customer_id": 501,
  "policy_id": 9012,
  "claim_type": "COLLISION",
  "incident_date": "2026-11-28",
  "filed_at": "2026-11-29T10:15:00Z",
  "claim_amount": "NumberDecimal(\"4200.00\")",
  "approved_amount": null,
  "status": "UNDER_REVIEW",
  "status_history": [
    { "status": "SUBMITTED",    "at": "2026-11-29T10:15:00Z" },
    { "status": "UNDER_REVIEW", "at": "2026-11-30T08:02:00Z" }
  ],
  "adjuster": { "id": "ADJ-17", "name": "..." },
  "documents": [ { "type": "PHOTO", "uri": "..." } ],
  "updated_at": "2026-11-30T08:02:00Z"
}
```

- `status` lifecycle: `SUBMITTED → UNDER_REVIEW → (APPROVED → PAID) | REJECTED`
- `claim_type` depends on the policy type. For example, AUTO has `COLLISION`, `THEFT` and `GLASS`, and HOME has `FIRE`, `WATER_DAMAGE` and `THEFT`.
- Index on `updated_at` for incremental extraction.
- Schema drift is **expected**. Optional fields appear over time, which exercises Section 11.

**Claims extraction API** (`claims-service`, from M2; ADR-021). This is the only way the data platform reads claims from M2 onward.

```
GET /v1/claims?updatedSince=2026-12-11T00:00:00Z&limit=500&cursor=<opaque>
Authorization: ApiKey <extraction key>

200 OK
{
  "items": [ { ...claim document... } ],
  "nextCursor": "eyJ1cGRhdGVkQXQiOi4uLn0=",   // null on the last page
  "asOf": "2026-12-11T10:00:00Z"
}
```

| Behaviour | Specification |
|---|---|
| Ordering | Sorted by `(updatedAt, claimId)`, so paging is stable while data changes |
| Cursor | Opaque, encoding the last `(updatedAt, claimId)`; keyset pagination, never `OFFSET` |
| Page size | `limit` from 1 to 1000; default 500 |
| Rate limit | 10 requests/s per API key. Excess requests get `429 Too Many Requests` with a `Retry-After` header |
| Errors | `503` when the service is unhealthy or the chaos profile is active; problem+json error bodies |
| Contract | OpenAPI 3 spec generated by springdoc and committed to `contracts/claims/claims-api-v1.yaml`. The Python extractor's contract test runs against it (§14) |
| Fields | The full document, including `status_history`, unchanged. The API does not flatten or "clean" anything, so Bronze stays faithful |

### 4.6 Data generator, simulator and data strategy

#### 4.6.1 Data strategy: synthetic first, public data for realism (ADR-016)

| Data source | Used for | Required? |
|---|---|---|
| **Synthetic generator** | All records in the four source systems; continuous change for incremental batch and CDC; controlled defects; any scale needed for benchmarks | **Yes** |
| **Public dataset → calibration** | Fits a *statistical profile* (distributions, mixes, correlations), so generated data behaves like real insurance data | Optional. The built-in `default` profile works without it. |
| **Public dataset → seed** | Optional realistic starting history, mapped into the four databases | Optional |
| **Public reference data → external source** | A file-based ingestion pipeline (§5.5) | Yes, from M2 |

Why the generator is still required:
- Public datasets are static, so they cannot drive CDC.
- They are usually one flat table, not four linked systems.
- Their defects are unknown, so they cannot serve as a DQ answer key.
- They are small, typically thousands of rows, so they cannot support the 1M–50M benchmarks.

Public data's role is to make the synthetic data **realistic**, not to replace it.

#### 4.6.2 Generator modes

| Mode | Purpose |
|---|---|
| `seed --size {small,medium,large} [--profile <name>]` | Bulk initial load through the **legacy import path** (direct database writes, §4.6.8). Sizes are customer counts: small 10k, medium 100k, large 500k (`--customers N` for any other). Measured in M1, small = 10k customers, ~23k policies, ~158k payments, ~1.9k claims, loaded in ~20 s. The databases must be empty, or `--reset` deletes their rows first. `--no-defects` gives a clean dataset. |
| `seed --from-dataset <name>` | Optional: build the starting history from a public dataset (§4.6.4). **Not built yet:** Q12 keeps M1 on calibration only; add it only if a demo needs "real-looking" history. |
| `simulate --rate N/s [--profile <name>]` | Continuous realistic traffic **through the Spring Boot service APIs** (sign-ups, policy sales, payments, claims and their lifecycles), to drive incremental batch and CDC |
| `calibrate --dataset <name> [--force]` | Fit a profile from a downloaded public dataset (§4.6.3). Built in M1 for the two datasets of Q11: `medical_cost` (HEALTH premium and age multipliers) and `auto_claims` (AUTO claim frequency). |
| `report [--manifest <file>]` | Compare the data in the databases with its profile (realism check, §4.6.7), read-only. With a seed manifest, also check that row counts match it. |
| `inject-defects [--customers N] [--rate R]` | A later **legacy batch import**: N new customers with their history, at the profile's defect rates (or `R` for every defect type). Every row's `created_at` / `updated_at` is the import time, so incremental extraction picks the batch up. |

#### 4.6.3 Statistical profiles and calibration

The generator never samples uniformly at random. It samples from a **profile**, a versioned YAML file in `generator/profiles/`.

| Profile parameter | Example | Drives |
|---|---|---|
| Customer age distribution | Empirical quantiles | `date_of_birth` |
| Country mix | `{US: 0.4, CA: 0.2, …}` | `country_code` |
| Policies per customer; policy-type mix | `AUTO 35%, HEALTH 25%, …` | Policy creation |
| Premium by `policy_type` × age band | Lognormal parameters or quantiles | `premium_amount` |
| Billing-frequency mix | `MONTHLY 70%, …` | Payment schedule |
| Payment behaviour segments | On-time 85%, sometimes late 12%, chronically late 3%, with a days-late distribution per segment | Payment status transitions; delinquency in Gold |
| Claim frequency per policy-year by `policy_type` | `AUTO 0.12, HOME 0.05, …` | Claim creation |
| `claim_type` mix per `policy_type` | `AUTO: COLLISION 60%, THEFT 15%, …` | `claim_type` |
| Claim amount by `claim_type` | Quantiles | `claim_amount` |
| Approval rate and processing-time distribution by `claim_type` | `p50 = 6 days, p90 = 21 days` | Claim lifecycle, Q4 metric |
| Seasonality (optional) | More AUTO claims in winter months | Time pattern in Gold |

**Calibration workflow**
1. `scripts/download_public_data.py <dataset>` downloads into `data/external/<dataset>/`, which is **git-ignored**. The Kaggle API token is read from the environment or `~/.kaggle/kaggle.json` and is never committed.
2. `generator calibrate --dataset <name>` reads the raw data. A mapping file, `generator/calibration/<name>.yaml`, says which public columns calibrate which profile parameters (for example `charges → premium by age band`). The tool fits **only** the mapped parameters.
3. The tool writes `generator/profiles/<name>.yaml` with a **provenance block**: dataset name, source URL, licence, download date, file checksum, and which parameters were *calibrated* and which were *assumed*.
4. The profile is committed; the raw dataset is not. The generator needs only the profile at runtime, so a fresh clone runs **without a Kaggle account**, using `default.yaml`, whose values are hand-written, documented assumptions.

Example profile excerpt:

```yaml
profile: kaggle_auto_claims_v1
provenance:
  dataset: <kaggle owner/dataset-slug>
  licence: CC0-1.0
  downloaded: 2026-12-15
  sha256: 9f2c…
  calibrated: [claim_amount_by_type, claim_frequency.AUTO]
  assumed: [payment_behaviour, country_mix]      # dataset has no such fields
claim_amount_by_type:
  COLLISION: {p10: 450, p50: 2100, p90: 9800, p99: 31000}
claim_frequency:
  AUTO: 0.12
```

**Choosing public datasets (done in M1).** A candidate must meet all of these:
- **Licence** permits reuse (for example CC0, CC BY or ODbL). An unknown or "other" licence means reject.
- **No real personal data.**
- **Documented origin.**
- **At least one field** that calibrates a profile parameter: premium, claim amount, claim type, age, claim frequency or processing time.

Typical candidates:
- A medical-cost dataset (age, BMI, smoker, region → charges), which shapes HEALTH premiums by age.
- A car-insurance claims dataset, which shapes AUTO claim frequency and amounts.

The final choices and their licences are recorded in `docs/data-sources.md`.

**As built in M1 (Q11 answered).** Two datasets, both with a reuse licence and a stated
origin: the **Medical Cost Personal Datasets** (`insurance.csv`, DbCL-1.0) fits the HEALTH
reference-band premium and its age multipliers from non-smoking policyholders, and the
**Analytics Vidhya Nov'22 Insurance Claims Dataset** (CC0-1.0) fits the AUTO claim
frequency per policy-year. The downloader is `scripts/download_public_data.py`; it writes
`data/external/<dataset>/manifest.json` with the retrieval date and the checksum of every
file, which the fitter copies into the profile's provenance block. The mappings in
`generator/calibration/<dataset>.yaml` support two fit kinds only:
`quantiles_by_age_band` and `rate`. An age band the dataset does not cover keeps the base
profile's multiplier, and the profile header says which bands those are. `docs/data-sources.md`
holds the licences, checksums and per-profile realism results.

Public insurance datasets almost never contain payment history. Payment behaviour therefore stays **assumed**, and the documentation says so. Analyses built on it are labelled as being based on simulated behaviour.

#### 4.6.4 Seeding from a public dataset (optional)

`seed --from-dataset <name>` uses a mapping file to turn each public row into a customer, a policy and, where the fields exist, claims. Fields the public data lacks (IDs, names, emails, addresses) are filled with Faker. Payments are derived from each policy's premium and billing frequency, using the profile's payment behaviour. After seeding, `simulate` continues as normal.

**Limitation:** public datasets are small, so this mode gives a realistic *starting history* only. It is never used for scale benchmarks, which always use `seed --size large`.

#### 4.6.5 Cross-system consistency

The generator is the only component that knows about all four systems. It keeps a registry of IDs: in simulate mode it takes them from the API responses, and in seed mode it assigns them itself. This guarantees:
- Every policy references an existing customer, except for injected orphans.
- Payments follow each policy's premium and billing frequency.
- Claims are filed only on policies that were active on `incident_date`, and `claim_type` matches `policy_type`.

Writes go to each service or database **independently**, with no distributed transaction. This naturally creates short timing gaps between systems, the realistic "orphans in flight" that §8.3 handles.

#### 4.6.6 Determinism and defect injection

All randomness comes from a single configurable seed, so the same seed, profile, size and **as-of date** always produce the same data. This keeps tests and benchmarks repeatable. Each customer has its own random streams derived from the seed, and defects draw from a separate stream, so a run with defects differs from a clean run only in the defective values. Nothing is generated on or after the as-of date (00:00 UTC, default today); timestamps have millisecond precision. Through the legacy path the identities also match, provided the database is fresh (§4.6.8).

Defects injected by default (configurable):

| Defect | Default rate | Expected handling |
|---|---|---|
| Uppercase or whitespace-padded email | 10% | Normalized in Silver (valid) |
| Invalid email format | 1% | Quarantined (`CUS-002`) |
| Missing email | 2% | Valid but flagged (email is optional) |
| Implausible date of birth (future, or age < 18 or > 110) | 0.5% | Quarantined (`CUS-003`) |
| Policy `end_date < start_date` | 0.3% | Quarantined (`POL-002`) |
| Orphan reference (policy → nonexistent customer) | 0.5% | Flagged, re-checked, escalated after 24 h (Section 8.3) |
| Duplicate delivery of the same record version (injected by the extraction and streaming tests: a source table cannot hold the same row twice) | test-only | Deduplicated in Silver |
| `approved_amount > claim_amount` (rate among approved or paid claims) | 0.3% | Quarantined (`CLM-002`) |
| Malformed CDC payload (injected into Kafka directly in tests) | test-only | Sent to the DLQ |

The generator **logs a ground-truth manifest** of what it injected. Tests compare the DQ results against this manifest (Section 14). Each run writes one JSON Lines file to `data/generator/manifests/` (git-ignored): a `run` line (command, profile, seed, as-of date, write path), one `defect` line per defect (record, field, value written, expected handling), `written` lines with the identity ranges each table received, and an `end` line with row counts. Rates apply per customer (email, birth date), per policy row (orphan, end date) or per approved claim. `simulate` logs the API-path defects (messy or malformed emails, the only ones the v1 APIs accept) the same way.

#### 4.6.7 Realism check

`generator report` compares a generated dataset with its profile: quantiles of numeric distributions, category shares and rates. A CI test fails if:
- a quantile deviates by more than **5%**, or
- a category share or a rate (claim frequency, approval rate, late-payment share) deviates by more than **2 percentage points**.

A check whose sampling error is too large to judge (three standard errors exceed its tolerance) is reported as **skipped**, with the sample size it needs, never as passed. At small size this skips most claim-level quantiles. Profile parameters the sources cannot reveal (product lines per customer, the individual payment-behaviour segments, lead times between unstored events) are listed as not checked. Claim processing time is measured only on claims old enough that even the slowest has been decided, and the late-payment share only on instalments whose outcome is known, so recent data does not bias them.

This proves the generator does what its profile says. The report is saved in `docs/data-sources.md` for each profile used in benchmarks.

#### 4.6.8 Two write paths into the source systems (ADR-019)

| Path | Who uses it | Validation | Represents |
|---|---|---|---|
| **API path** | `simulate` (normal traffic) | Full service validation and business rules, except the documented `customer-service` v1 email gap (§4.2) | Day-to-day application usage |
| **Legacy import path** | `seed` (bulk load), `inject-defects` | **None.** Direct SQL or Mongo writes that bypass the services | An old migration script or batch import, which is how bad data really enters company systems |

Why there are two paths:
- If everything went through strictly validated APIs, the lake would receive almost no bad data, and the data quality layer could not be demonstrated.
- Bulk-seeding millions of rows over REST is too slow for benchmarks.

Every row written by the legacy path is marked in the generator's ground-truth manifest, so tests can tell where each defect came from.

How the legacy path writes (M1):
- **Credentials:** `<db>_app` and `claims_app`, like an old import script holding the application's credentials (§13). It never uses the owner or superuser roles. `report` and `simulate` read with the `_extract` roles.
- **Identities** are reserved from the databases: `nextval` on each table's identity sequence and `$inc` on the `counters` documents claims-service numbers claims from. The services then keep numbering after the imported rows, so the two paths never collide. Reserved values are not reused, so numbering may have gaps.
- **Atomicity:** each PostgreSQL database is loaded in one transaction, committed at the end. Claims inserted by a failed run are deleted again.
- **Timestamps:** `seed` keeps the history's own `created_at` / `updated_at` (the system appears to have run for years); `inject-defects` stamps them with the import time.
- **Documents** have the shape claims-service writes: same field names, `Int64` ids, `Decimal128` amounts, BSON dates, null fields omitted.

### 4.7 Business services (Spring Boot)

The four source systems are real applications (ADR-018), so CDC and extraction work against data that applications actually produced.

| Service | Database | Key endpoints (v1) | Business rules enforced |
|---|---|---|---|
| `customer-service` | `crm_db` (PostgreSQL) | `POST /v1/customers`, `GET`, `PATCH /v1/customers/{id}`, `DELETE /v1/customers/{id}` (soft delete); the same four under `/v2/customers` | Required names, registration date; v1 email gap, strict in v2 (§4.2). v1 is deprecated (§11) |
| `policy-service` | `policy_db` (PostgreSQL) | `POST /v1/policies`, `GET /v1/policies/{id}`, `POST /v1/policies/{id}/activate`, `/lapse`, `/cancel`, `/expire` | Status state machine (§4.7.1); `end_date ≥ start_date`; premium > 0; **writes outbox events** (M4) |
| `payment-service` | `payment_db` (PostgreSQL) | `POST /v1/payments` (bill an instalment), `GET /v1/payments/{id}`, `POST /v1/payments/{id}/complete` (body: `method`), `/fail`, `/refund` | A payment cannot be completed twice; a refund only after completion; `payment_date` set on completion (§4.7.1) |
| `claims-service` | `claims_db` (MongoDB) | `POST /v1/claims`, `GET /v1/claims/{claimId}`, `POST /v1/claims/{claimId}/review` (body: adjuster), `/approve` (body: `approvedAmount`), `/reject`, `/pay`; **`GET /v1/claims` extraction API** (§4.5, M2) | Claim lifecycle (§4.7.1); `approved_amount ≤ claim_amount`; appends to `status_history` on every transition |

**Cross-service references.** Services do **not** call each other synchronously. For example, `policy-service` does not check with `customer-service` that a customer exists. This keeps the systems independent, and it is a realistic source of the cross-system orphans the lake must handle (§8.3).

**Conventions (all services, including `data-api-service`)**

| Area | Choice |
|---|---|
| Language and runtime | **Java 21 LTS** (ADR-023), Eclipse Temurin distribution; the current Spring Boot release (it must support Java 21), pinned in `infrastructure/VERSIONS.md`. Virtual threads enabled (`spring.threads.virtual.enabled=true`): the services are I/O-bound, and this keeps thread memory low. |
| Build | **Maven** multi-module build: `services/pom.xml` is the parent and aggregator, and each module has its own `pom.xml`. A shared `common` module holds error handling, API-key security, the chaos profile and logging. Maven Wrapper (`./mvnw`). Details in §15.4.3. |
| Persistence | Spring Data JPA (PostgreSQL), Spring Data MongoDB (claims); Flyway for PostgreSQL schemas; Mongo indexes created on startup |
| API docs | springdoc-openapi; each spec is committed as `contracts/<source>/<service>-v1.yaml` (`customer-service` also has `-v2.yaml`) and CI fails if a fresh export differs |
| Observability | Actuator health/readiness; Micrometer Prometheus registry; JSON logs with a `traceId` |
| Resilience demo | `chaos` Spring profile, configurable at runtime through an admin endpoint: add latency, return `503` at a set rate, or refuse all requests (simulated outage) |
| Memory | Heap sized with `-XX:MaxRAMPercentage` from a 384 MB container limit, target ≤ 350 MB RSS (§15.2, §15.4.4) |
| Tests | JUnit 6 (the Spring Boot 4 line), Spring Boot slice tests (`@WebMvcTest`, `@DataJpaTest`), Testcontainers for PostgreSQL and MongoDB |

#### 4.7.1 Lifecycle rules and error codes

Rules the contracts above leave open, as implemented in M1. Any transition not listed is refused.

| Service | Allowed transitions | Notes |
|---|---|---|
| `policy-service` | `PENDING → ACTIVE`; `ACTIVE → LAPSED`, `CANCELLED` or `EXPIRED` | A `PENDING` policy cannot be cancelled (it never took effect). `/expire` is accepted only once `end_date` has passed (UTC); nothing expires policies automatically in v1, the simulator calls it. `policy_number` is assigned by the database. |
| `payment-service` | `PENDING → COMPLETED` or `FAILED`; `FAILED → COMPLETED`; `COMPLETED → REFUNDED` | `FAILED → COMPLETED` is a retried collection, which sets `payment_date` then. `REFUNDED` is final. |
| `claims-service` | `SUBMITTED → UNDER_REVIEW → APPROVED` or `REJECTED`; `APPROVED → PAID` | Review assigns the adjuster. `PAID` and `REJECTED` are final. `claim_id` comes from a per-year counter and skips numbers already taken (e.g. by the legacy path). |
| `customer-service` | soft delete only | `DELETE` is idempotent and keeps the first `deleted_at`; `404` only for an id that never existed. A deleted customer reads as `404`. |

| Status | When |
|---|---|
| `400` | Request validation (field errors in `errors`) |
| `401` / `403` | Missing or unknown API key / key without the needed role (§13) |
| `404` | Unknown id |
| `409` | Transition not allowed from the current status, including concurrent transitions: each transition locks the row (PostgreSQL) or is a conditional update (MongoDB), so exactly one of two racing requests wins |
| `422` | A business rule on valid input: `approved_amount > claim_amount`, or a claim whose `incident_date` is in the future |

Every error body is RFC 9457 problem+json.

---

## 5. Ingestion

### 5.1 Batch ingestion (Python)

**Algorithm (per source entity, per run):**

1. Read `last_watermark` from `platform_meta.ingestion_watermarks`.
2. Compute the window: `[last_watermark − overlap, extraction_start)`. The default `overlap` is 5 minutes, to catch rows from transactions that committed late.
3. Compute a deterministic `batch_id = sha256(source | entity | window_start | window_end)[:16]` (ADR-006).
4. Register the batch in `platform_meta.batch_runs` with status `RUNNING`.
5. Extract `WHERE updated_at >= window_start AND updated_at < window_end`, using a server-side cursor and a configurable chunk size (default 50k rows).
6. Write the chunks as Parquet to a **staging prefix** in the Bronze bucket, `s3a://bronze/_staging/<batch_id>/`. Add the Bronze metadata columns (Section 6.3) and do **no business transformation**.
7. Move the staged files into the final Bronze path, then mark the batch `COMMITTED` together with its row count and file list (the manifest).
8. Advance the watermark to `window_end`, but **only after** the commit.
9. Emit metrics: rows, bytes, duration, lag (Section 12).

**Guarantees.** A failure anywhere before step 7 leaves no visible Bronze data, and the watermark does not move. Re-running the same window writes the same `batch_id` to the same path and replaces it, so there are no duplicates. Rows extracted twice because of the overlap window are removed by Silver deduplication on `(pk, source_version)`.

**MongoDB specifics.** The extractor stores the full original document as a JSON string column `_raw_document`, plus the promoted keys `claim_id`, `updated_at` and `_id`. It does not flatten the document; that is Silver's job. This keeps Bronze faithful even under schema drift.

**Connection resilience.** On connection errors, retry 5 times with exponential backoff and jitter. After that the task fails and Airflow's retry policy takes over (Section 9.3).

**As built (M1).** `uv run python -m ingestion.extract --all`, or named contracts, or one replay window with `--window-start`/`--window-end`. Prints one JSON summary per contract.
- **`batch_id` input.** The window bounds are written as UTC ISO-8601 with microseconds and a `Z`, e.g. `crm|customers|2026-12-12T08:00:00.000000Z|2026-12-12T10:00:00.250000Z`, so equal instants always give the same id.
- **Window end from the source's clock.** `extraction_start` is `clock_timestamp()` of the Postgres source, or `localTime` of MongoDB, not the host's clock. The window is compared with `updated_at` values the source wrote with its own clock, so host clock skew cannot skip rows.
- **First run.** With no watermark, the window starts at `1970-01-01T00:00:00Z` and the whole history lands in one batch, in chunks.
- **The watermark means "everything before it is in Bronze".** It moves to `window_end` only if the window starts at or before it and ends after it. Only a window starting at 1970-01-01 creates an entity's first watermark. A replay of a window inside history, or one beyond a gap, lands and commits its batch but leaves the watermark alone, and it never moves backwards.
- **Deterministic re-runs.** Rows are read in `(watermark, primary key)` order. `batch_runs.ingested_at` is set by a batch's first attempt and kept by every retry and re-run. Every record's `_ingested_at` and the `ingest_date` folder (its UTC date) come from it. The same window therefore always rewrites the same files with the same bytes. A re-run first clears what an interrupted attempt left in `_staging/<batch_id>/`, and its commit removes files of an earlier run that it did not write again.
- **The manifest decides what a batch contains.** `batch_runs.files` of a `COMMITTED` batch is authoritative; Silver reads those keys, never a listing of the folder. A batch whose process was killed stays `RUNNING`: never visible, watermark unchanged.
- **Retries.** Connection errors to the source or the object store are retried 5 times within the **same** batch (same `batch_id`, `attempt` counts up), with full-jitter backoff up to `min(30 s, 2^n s)`. Any other error marks the batch `FAILED` and stops that entity. Losing the `platform_meta` connection itself fails the run, which is safe: the batch stays `RUNNING` or `FAILED`, uncommitted, and the next run repeats the window.
- **Formats.** Parquet with zstd, `chunk_size` rows per file (default 50,000), named `part-00000.parquet`, … MongoDB documents are stored as **relaxed Extended JSON** (`$oid`, `$date`, `$numberDecimal` kept), in the document's own key order.
- **Metrics (step 9)** are one JSON log line per batch (`rows`, `bytes`, `duration_s`, `lag_s` = commit time minus `window_end`) and the `row_count`/`bytes` columns of `batch_runs`, until the Pushgateway arrives (§12.1).
- **Measured** on the M1 `small` seed: the first full run landed 10,001 customers, 23,330 policies, 157,685 payments (4 files) and 1,924 claims in about 10 s.

**`platform_meta` (M1).** Tables `ingestion_watermarks`, `batch_runs` (window, status, attempt, `ingested_at`, row count, bytes, file manifest, contract version, API cursor, error) and `dq_results`. They are versioned SQL in `ingestion/metadata/sql/`, applied once per file by `uv run python -m ingestion.metadata migrate` as `platform_owner`. It is not Flyway, which stays the services' tool (§4.1). Jobs write as `platform_app` (DML only); readers such as the dashboard use `platform_extract` (read-only). The dataset registry arrives with the first Gold dataset.

**API extraction (claims, from M2).** The claims extractor reads the Claims API (§4.5) instead of MongoDB. The same steps 1–9 apply, with these differences:
- The window maps to `updatedSince = window_start − overlap`. The extractor follows `nextCursor` until it is null or until it reaches records with `updatedAt ≥ window_end`.
- **`429` responses:** the extractor waits for `Retry-After` and retries without counting it as a failure. It also self-limits below the published rate.
- **`5xx` responses and timeouts:** exponential backoff, up to 5 attempts per page.
- **Resumable paging:** after each page is written to staging, the last cursor is stored in `batch_runs`. A retried task resumes from that cursor instead of page 1. The output is unchanged, because the same window always yields the same pages.
- Each item is stored in `_raw_document` exactly as the API returned it.

**As built in M2.** `ingestion.sources.ClaimsApiSource`, chosen by `sources.for_contract` for the claims contract; `CLAIMS_SOURCE=mongo` restores the M1 path for comparisons and the NiFi POC. Decisions taken:
- **Page size** is `min(chunk_size, 500)`, so a small chunk size still gives more files and a page never exceeds the API's page limit. Pages are followed until `nextCursor` is null.
- **The window end stops the read.** Items are ordered by `updated_at`, so the first one at or after `window_end` ends the batch and belongs to the next window; no item is in two batches.
- **The source's clock is the API's.** `now()` is the `asOf` of a one-item page, so the window end still comes from the source (§5.1), not the host.
- **`429` is not a failure.** It waits for `Retry-After` and asks again; `5xx` and transport errors back off up to five attempts per page, then fail the batch, and the extractor's retry policy re-runs it. The client also paces itself just under 10 requests/s, so a healthy service is rarely throttled.
- **Resumable paging.** A page's cursor is written to `batch_runs.cursor` only after that page is staged. A retried attempt adopts the staged files (their rows and bytes are counted from the files), continues after the cursor, and stages the next pages as `part-00002`, …: no page is read twice and `row_count` still covers the whole batch. A re-run of a *finished* batch starts from the beginning, because its staged files are gone.
- **Identical Bronze.** Each item is decoded from the API's relaxed Extended JSON and re-encoded with the MongoDB reader's options, so `_raw_document` is byte-identical to the direct read. Measured on the M1 dataset: 1,924 claims read through the API and directly from MongoDB gave the same four files, 1,924 rows and the same checksum.

### 5.2 CDC ingestion (Debezium → Kafka → Spark)

**Debezium connector (`payments-cdc`):**
- PostgreSQL connector, `pgoutput` plugin, dedicated replication slot and publication.
- `snapshot.mode = initial`: the first start loads all existing rows as `op = 'r'` events.
- Topic `nexus.payment_db.public.payments`, 3 partitions, **message key = `payment_id`**. This guarantees per-payment ordering within a partition.
- Converter: JSON with the Debezium envelope (`before`, `after`, `op`, `ts_ms`, `source.lsn`, `source.txId`). Schema Registry and Avro are deferred (ADR-008).
- Heartbeats enabled (every 10 s), so the replication slot advances even when the table is quiet while other tables in `payment_db` write WAL. A plain heartbeat does not move the slot, so each heartbeat also runs `heartbeat.action.query`: `pg_logical_emit_message(true, 'edl-heartbeat', …)`, a transactional logical message (after a restart Debezium skips WAL until it sees a commit). A Kafka Connect `Filter` drops the message record (topic `nexus.payment_db.message`) before Kafka; Connect still stores its offset, so the slot moves on. Found by the M6 F3 chaos test: without it the slot held 1.2 GB after Debezium resumed (`rb-replication-slot.md`).
- Kafka Connect DLQ topic `dlq.payments-cdc` for conversion failures.

**Streaming job (`stream_payments_cdc`):**
- Reads from Kafka with `startingOffsets = earliest` on the first run; after that, it resumes from the checkpoint.
- The checkpoint is stored in the platform bucket at `s3a://platform/checkpoints/stream_payments_cdc/` (and `…/stream_policy_events/` for the outbox stream).
- Micro-batch trigger every 30 s (configurable).
- For each micro-batch (`foreachBatch`):
  1. Parse the envelope. Unparseable records are written to `s3a://bronze/_dlq/payments_cdc/` together with the raw bytes and the error.
  2. **Append** all parsed events to the Iceberg table `bronze.payments_cdc` (ADR-003). This is the full history and the event log. It is **append-only**: no `UPDATE`, `MERGE` or row-level `DELETE`, ever. The only deletions allowed are retention drops of whole expired partitions (§6.6).
  3. Deduplicate within the micro-batch, keeping the event with the highest `source.lsn` per `payment_id`.
  4. Run `MERGE INTO silver.payments` with these clauses:
     - `WHEN MATCHED AND src.lsn > tgt._source_lsn AND src.op = 'd'` → set `_is_deleted = true`
     - `WHEN MATCHED AND src.lsn > tgt._source_lsn` → update
     - `WHEN NOT MATCHED AND src.op <> 'd'` → insert
  5. Run the DQ rules for payments. Failing rows go to `silver.quarantine_payments` instead of `silver.payments`.

**Why this is correct under duplicates and reordering.** Ordering is decided by the **source log sequence number (LSN)**, not by arrival time (ADR-007). An event that is duplicated or arrives late, with an LSN ≤ the stored `_source_lsn`, does not change anything. Replaying a micro-batch after a crash re-applies the same `MERGE`, which is idempotent.

**Exactly-once Bronze append (Iceberg).** Inside `foreachBatch`, the Bronze append is written with the Iceberg snapshot properties `edl.stream-query = <query name>` and `edl.stream-epoch = <batchId>`. Before appending, the job checks whether a snapshot of the table already carries that `(query, epoch)` pair. If it does, the append is skipped.

The order inside each micro-batch is: **Bronze append, then Silver `MERGE`**. If the job crashes between the two, the replay skips the Bronze append (already committed) and re-applies the idempotent `MERGE`. The Spark checkpoint advances only after both steps succeed.

**Outbox CDC: policy domain events (from M4; ADR-020)**

- Second connector `policy-outbox` on `policy_db`, capturing **only** `public.outbox`, with Debezium's **Outbox Event Router** transform.
- Routing:
  - `aggregate_type = Policy` → topic `nexus.policy.events`
  - Message key = `aggregate_id`
  - Message value = `payload`
  - Headers = `event_id`, `event_type`, `event_version`
- Streaming job `stream_policy_events`:
  - Appends to the Iceberg table `bronze.policy_events`: append-only, with the same exactly-once epoch rule as payments.
  - Deduplicates by `event_id`. The outbox gives at-least-once delivery, so duplicates are possible.
  - Appends to `silver.policy_events`, a fact table of business events.
- The policy table itself stays on batch ingestion (§3.3). The two pipelines capture different things: **table state** (batch) and **business events** (outbox).

| | `payments` (table CDC) | `policy` events (outbox) |
|---|---|---|
| Event shape | Row `before` / `after` images | Business event, e.g. `PolicyLapsed {policyId, oldStatus, newStatus, effectiveDate}` |
| Coupled to the database schema | Yes: a column rename breaks consumers | No: the payload is a versioned contract the service owns |
| Needs application changes | No | Yes (the service writes outbox rows) |
| Best for | Replicating state | Analytics on business events, integration between systems |

An ADR comparing the two styles, written after M4 with real observations, is a deliverable.

### 5.3 Event identity (shared across batch and CDC)

Every Bronze record carries:

```
_record_id = sha256(source_system | entity | primary_key | source_version)
source_version = source.lsn          (CDC)
               = updated_at (µs)      (batch: microseconds since 1970-01-01 UTC, int64)
               = event_id             (outbox events)
```

Equal `_record_id` means the same version of the same record, so it is safe to deduplicate. This is the rule that lets batch and streaming share Bronze without conflicts.

The hash input is the four parts joined by `|`; a composite primary key joins its parts with `,`; the digest is lower-case hex. Batch `source_version` is an integer so that it orders like an LSN, which is what the Silver `MERGE` guard compares.

### 5.4 NiFi proof of concept (Phase 2)

Re-implement **claims ingestion** in NiFi (`QueryRecord`/`GetMongo` → `PutS3Object`) and land it in an isolated path `bronze_poc/nifi/claims/`. Compare it with the Python extractor on throughput, ease of change, failure behaviour, observability and testability. Record the outcome in an ADR. This covers the job requirement "POC on integration patterns".

**As built in M5.** `GetMongo` → `CryptographicHashContent` → `PutS3Object`, deployed as code through NiFi's REST API (`ingestion/nifi/claims_poc.py`, `infrastructure/compose/nifi.yml`). It lands the same 1,967 claims as the Python extractor, with identical content. The comparison and the decision to keep Python are in [ADR-026](../decisions/ADR-026-nifi-comparison.md).

### 5.5 External file ingestion (from M2, ADR-017)

This simulates a third party (a vendor or a data provider) delivering files, which is the third common ingestion pattern alongside database extraction and CDC.

**Flow**
1. Files arrive in the **landing zone** `s3a://landing/external/<dataset>/`. In dev they are dropped by `scripts/drop_external_file.py` or uploaded manually.
2. The file ingestion job lists new files and identifies each one by the **SHA-256 of its content**. A file that was already ingested, even under a different name, is skipped. This makes re-delivery idempotent.
3. It validates the file's format, header and column types against `contracts/external/<dataset>.yaml`.
4. A **valid** file is landed in `s3a://bronze/external/<dataset>/ingest_date=…/batch_id=<file hash>/` with the standard metadata columns plus `_source_file` and `_file_checksum`. The original is then moved to `s3a://landing/_archive/<dataset>/`.
5. An **invalid** file is moved to `s3a://landing/_rejected/<dataset>/` with a sidecar `.reason.json`, and an alert fires. It is never partially loaded.

**Datasets**

| Dataset | Content | Used in |
|---|---|---|
| `external.country_region` (first) | ISO 3166 country code → region and sub-region, from an open-data source (Kaggle or similar, licence checked) | Silver customers enrichment, giving `region` in `gold.customer_360` |
| `external.market_benchmark` (optional) | The public insurance dataset used for calibration, aggregated to market averages | Comparing Nexus averages with the market in `gold.claims_analytics` |

Reference data is small and changes rarely. Silver keeps the latest valid version of each reference table, and earlier versions remain in Bronze.

**As built in M2.** `kind: file` in a contract (§11.1) marks a file source: no watermark, and `primary_key` is the logical key of a row. `uv run python -m ingestion.external external.country_region` (or `--all`) runs the job; `scripts/drop_external_file.py` plays the vendor and can deliver a deliberately broken file. Decisions taken:
- **CSV only**, UTF-8 with a header. A file must match the contract's columns exactly — an unknown column is a drift that someone must decide on, so it is rejected, not ignored.
- **Identified by content.** `batch_id` and the Bronze folder are `sha256(file)[:16]`, and a `COMMITTED` row in `batch_runs` is what marks a checksum ingested, so a re-delivery under another name is archived without a second load.
- **Whole file or nothing.** Validation runs over every row before the first byte is staged; the first problem raises a stable code (`unsupported_format`, `encoding`, `empty_file`, `header_mismatch`, `missing_value`, `invalid_type`, `duplicate_key`) and the file is rejected with a `.reason.json` sidecar.
- **No window, no watermark.** A file batch records a 1 µs window to satisfy the `batch_runs` check and never advances a watermark.
- **`_source_version`** for file rows is the ingestion time in microseconds, the same scale as a batch row's `updated_at`, so the Silver `MERGE` guard keeps the latest delivered version of a reference record.
- The sidecar is written before the file is moved, so a rejected file never appears in `_rejected/` without its reason.

---

## 6. Data lake storage

### 6.1 Buckets and layout

**One bucket per layer** (ADR-024). Access control is granted per bucket, which every S3-compatible backend enforces the same way (ADR-002).

```
s3a://landing/                           external file drops (§5.5)
└── external/<dataset>/                  incoming files; _archive/, _rejected/ alongside

s3a://bronze/                            raw, replayable
├── crm/customers/ingest_date=2026-12-11/batch_id=ab12…/part-*.parquet
├── policy/policies/ingest_date=…/batch_id=…/
├── policy/policy_events/                (Iceberg table bronze.policy_events: append-only)
├── claims/claims/ingest_date=…/batch_id=…/
├── payment/payments_cdc/                (Iceberg table bronze.payments_cdc: append-only)
├── external/<dataset>/ingest_date=…/batch_id=<file hash>/
├── _staging/<batch_id>/                 (transient; same bucket as the final path, so commit is an in-bucket copy)
└── _dlq/payments_cdc/

s3a://silver/                            Iceberg namespace silver.* (incl. quarantine tables)
s3a://gold/                              Iceberg namespace gold.*

s3a://platform/                          platform internals, not data products
├── checkpoints/<stream>/                (Spark Structured Streaming)
├── spark-events/                        (Spark event logs for the history server)
└── warehouse/                           (Iceberg catalog default location; unused when namespaces set LOCATION)
```

Bucket names come from environment variables (`BUCKET_LANDING`, `BUCKET_BRONZE`, `BUCKET_SILVER`, `BUCKET_GOLD`, `BUCKET_PLATFORM`, §15.4.1) and are never hard-coded.

**Access matrix** (R = read and list; W = write and delete; "–" = no access). Each component has its own key pair (§13):

| Component | `landing` | `bronze` | `silver` | `gold` | `platform` |
|---|---|---|---|---|---|
| External file drop (`drop_external_file.py`, a simulated vendor) | W | – | – | – | – |
| Batch extractors and file ingestion job | R/W (move to `_archive/`, `_rejected/`) | R/W (staging, commit, idempotent re-run) | – | – | – |
| Spark batch transforms (Silver/Gold builds) | – | R | R/W | R/W | R/W (`spark-events/`) |
| Spark streaming jobs | – | R/W (CDC tables, DLQ) | R/W (Silver upserts) | – | R/W (`checkpoints/`, `spark-events/`) |
| Lake maintenance job (compaction, snapshot expiry, retention, staging clean-up) | R/W | R/W | R/W | R/W | R/W |
| Trino | – | R (debugging CDC Bronze) | R | R | – |
| `data-api-service` | – (reads only through Trino) | – | – | – | – |

**Retention is enforced by platform jobs**, not by bucket lifecycle rules, because lifecycle features differ between S3-compatible backends and are not part of the portable S3 subset the platform relies on (§6.6).

Per-bucket capacity metrics also show storage use per layer, with no extra work (§12.1).

### 6.2 Formats

| Layer | Format | Why |
|---|---|---|
| Bronze (batch) | Plain Parquet, partitioned by `ingest_date`, sub-foldered by `batch_id` | Simple, replayable, and overwriting one batch is trivial |
| Bronze (CDC and outbox events) | **Apache Iceberg, append-only** (`bronze.payments_cdc`, `bronze.policy_events`) | Atomic micro-batch commits; exactly-once through snapshot properties (§5.2); compaction of the many small files that streaming produces; schema evolution when the Debezium envelope or event payload changes; queryable from Trino for debugging |
| Silver | Apache Iceberg | Needs `MERGE`, deletes, schema evolution and snapshots for rollback |
| Gold | Apache Iceberg | Atomic publish, time travel for "what did the report say yesterday" |

### 6.3 Bronze metadata columns (every Bronze record)

| Column | Description |
|---|---|
| `_record_id` | Section 5.3 |
| `_source_system` | `crm`, `policy`, `payment`, `claims`, `external` |
| `_source_entity` | Table or collection name |
| `_batch_id` | Batch ID, or streaming epoch ID |
| `_ingested_at` | UTC time the record was landed |
| `_source_version` | LSN or `updated_at` |
| `_op` | `c`/`u`/`d`/`r` for CDC; `upsert` for batch; `event` for outbox events |
| `_contract_version` | Data-contract version the extractor ran with |

Types (batch Parquet, M1): `_source_version` int64, `_ingested_at` timestamp (µs, UTC), `_contract_version` int32, the rest strings; all metadata columns are non-null. Source columns keep their contract type (`decimal` with the contract's precision and scale, `timestamp` as µs UTC, `json` as text) and are always **nullable** in Bronze: a NULL the contract forbids is a finding for the quality checks (§8), not a reason to lose the batch. A value of the wrong type fails the batch. A document source has `_raw_document` (non-null) and only its promoted keys as columns (§5.1).

### 6.4 Partitioning (initial; revisited with benchmarks in M3)

| Table | Partition spec | Rationale |
|---|---|---|
| Bronze (batch, plain Parquet) | `ingest_date` folders | Replay and retention are by ingestion day |
| `bronze.payments_cdc`, `bronze.policy_events` (Iceberg) | `days(_ingested_at)` (hidden partitioning) | Replay windows and retention drops by day; a whole-partition drop is a metadata-only operation that keeps the table append-only |
| `silver.customers` | none (or `bucket(8, customer_id)` at large scale) | Small dimension |
| `silver.policies` | none | Small dimension |
| `silver.payments` | `months(due_date)` | Most queries filter by billing period; `due_date` never changes |
| `silver.claims` | `months(filed_at)` | Analysis is by filing period; immutable column |
| `gold.*` | Per dataset (Section 7.4) | |

> **Note.** project.md showed `year=/month=/day=` folders for Bronze. This spec uses a single `ingest_date=YYYY-MM-DD` partition, which is simpler to prune and to overwrite. See ADR-003.

### 6.5 File sizing and maintenance
- Target data file size: 128–256 MB in Silver and Gold.
- A daily maintenance job runs the Iceberg procedures `rewrite_data_files` (compaction), `expire_snapshots` (keep 7 days) and `remove_orphan_files`, and cleans `s3a://bronze/_staging/` entries older than 24 h.
- **CDC Bronze tables need compaction the most.** A 30 s trigger creates about 2,900 small commits a day per stream. Compaction of the previous day's partitions runs nightly. Compaction rewrites files but not rows, so the tables stay append-only in content. `expire_snapshots` on Bronze CDC tables keeps the snapshots that carry `edl.stream-epoch` for at least the Kafka retention period (7 days), so exactly-once checks keep working.

### 6.6 Retention

| Data | Retention |
|---|---|
| Bronze | 90 days in dev (configurable). It is the replay source, so longer is better if disk allows. Plain Parquet: delete expired `ingest_date` folders. Iceberg CDC tables: drop whole expired `days(_ingested_at)` partitions (the only deletion allowed). |
| Kafka topics | 7 days |
| Silver/Gold snapshots | 7 days |
| Quarantine | Until resolved, plus 30 days |

---

## 7. Processing: Bronze → Silver → Gold

### 7.1 Silver design rules
- **Current-state tables**, one row per business key, carrying `_source_version`, `_is_deleted`, `_first_seen_at`, `_last_updated_at` and `_last_batch_id`.
- Loaded with `MERGE` keyed on the primary key and guarded by `src._source_version > tgt._source_version`. This makes the load idempotent and safe to apply in any order.
- **Standardization:**
  - Trim strings.
  - Lowercase emails.
  - Normalize phone numbers to E.164 where possible; otherwise keep the original and flag it.
  - Use upper-case enum codes.
  - Cast types to the contract.
- Claims are flattened. `status_history` becomes the child table `silver.claim_status_events`, and `closed_at` is derived from it. The original document is kept in `_raw_document`.
- Records that fail any `error`-severity rule go to `silver.quarantine_<entity>`, **not** to the main table (Section 8).
- Slowly changing history (SCD Type 2) is **not** in v1. Bronze keeps the full history, so it can be added later without loss (see Q6).

### 7.2 Silver tables

| Table | Grain | Source |
|---|---|---|
| `silver.customers` | 1 row per `customer_id` | `bronze/crm/customers` |
| `silver.country_region` | 1 row per `country_code` | `bronze/external/country_region` (§5.5) |
| `silver.policies` | 1 row per `policy_id` | `bronze/policy/policies` |
| `silver.payments` | 1 row per `payment_id` | Iceberg `bronze.payments_cdc` (from M4; batch Bronze before that) |
| `silver.claims` | 1 row per `claim_id` | `bronze/claims/claims` |
| `silver.claim_status_events` | 1 row per (`claim_id`, status change) | Flattened from claims |
| `silver.policy_events` | 1 row per `event_id` (append-only fact) | Iceberg `bronze.policy_events` (outbox, M4) |
| `silver.quarantine_<entity>` | 1 row per rejected record version | All of the above |

### 7.3 Processing modes
- **Incremental (default):** process only the Bronze batches committed since the last successful Silver run. `platform_meta.batch_runs` lists the committed batches; `silver_batches` records which of them each Silver table already holds, written in the same transaction that marks the run COMMITTED in `silver_runs`, so a failed run leaves its batches pending. Every attempt gets its own run id, so a re-run or a rebuild keeps the earlier run's record.
- **Order of a run:** read the pending batches through the manifest, keep each key's newest `_source_version`, standardize, check, then write. Rule counts are computed **before** the write, so a rule that cannot run (for example a missing reference table) fails the run with nothing written. The Silver table gets one Iceberg commit and the quarantine table its own.
- **Full rebuild:** a parameterized DAG run that rebuilds a Silver table from all Bronze data. This is used after a logic fix. It must produce the same result as incremental processing (tested in Section 14).

### 7.4 Gold datasets

Every Gold dataset has an owner, a grain, a refresh schedule, a definition in the data dictionary and a **dataset version**. A breaking change to a definition creates `gold.<name>_v2` alongside v1.

| Dataset | Grain | Key columns | Refresh | Partition |
|---|---|---|---|---|
| `gold.customer_360` | 1 row per customer | `customer_id`, `full_name`, `email_masked`, `country_code`, `region`, `active_policy_count`, `total_annual_premium`, `lifetime_paid`, `outstanding_amount`, `overdue_amount`, `claim_count`, `total_claimed`, `last_payment_at`, `is_active_customer` | Daily | none |
| `gold.monthly_revenue_v2` | Month × `policy_type` | `revenue_month`, `policy_type`, `completed_payment_count`, `gross_revenue`, `refunds`, `net_revenue` | Daily (current month recomputed; closed months frozen after reconciliation) | none |
| `gold.monthly_revenue` (v1, superseded) | Month × `policy_type` | As v2, but `gross_revenue` counts `COMPLETED` payments only, so a refunded payment is subtracted without having been added | As v2 | none |
| `gold.claims_analytics` | Month × `policy_type` × `claim_type` | `claim_count`, `total_claimed`, `total_approved`, `approval_rate`, `avg_processing_days`, `p50_processing_days`, `p90_processing_days`, `open_claims` | Daily | `filed_month` |
| `gold.claim_outcomes` (M6) | 1 row per claim whose policy is in Silver | `claim_id`, `filed_month`, `policy_type`, `claim_type`, `claim_amount`, `approved_amount`, `is_decided`, `is_approved`, `processing_days` (unrounded), `is_open` | Daily, with `claims_analytics` | `filed_month` |
| `gold.policy_performance` | Month × `policy_type` | `active_policies`, `new_policies`, `lapsed_policies`, `premium_written`, `claims_paid`, `loss_ratio` (= claims_paid / premium_earned). From M4, `new_policies` and `lapsed_policies` are counted from `silver.policy_events`, which captures *when* each transition happened rather than comparing daily snapshots | Daily | none |
| `gold.payment_delinquency` | 1 row per overdue payment, as of a date | `as_of_date`, `customer_id`, `policy_id`, `payment_id`, `amount`, `days_overdue`, `aging_bucket`, `policy_type` (added in M6; null on earlier days) | Daily snapshot | `as_of_date` |

Gold builds **join across source systems**: customers ↔ policies ↔ payments ↔ claims. This is where the integration value appears. Orphans (Section 8.3) are excluded from joined metrics and counted in a DQ metric, never silently dropped.

**Publishing pattern:** Gold tables are written with `INSERT OVERWRITE` (or `MERGE`) in a single Iceberg commit, **after** the DQ gate passes. Readers therefore never see a half-built table. If the gate fails, the previous snapshot stays live.

**Publish log (M6).** Each dataset of each run of `processing/gold/build.py` writes one row to `platform_meta.gold_publishes` (`003_gold_publishes.sql`): `PUBLISHED` with its snapshot id, row count and exclusions; `BLOCKED` by the gate, with the reason; or `FAILED`, with the error. The rows of one run share a `job_id`, plus the Airflow run id when orchestrated. The Data API reads its exclusions and "last Gold publish" from here.

**Adding a column is not a new version.** A new column goes last, so existing readers are unaffected (`processing/common/tables.py` `add_columns_sql` adds it in place); changing what an existing column means is a new version.

#### 7.4.1 Gold column definitions (v1, decided for M3)

The table above names the columns; this section says what each one means. These definitions are part of the contract with the business (§2.1), so a later change to one is a new dataset version.

**Common rules**
- Every dataset is computed **as of a date**, `as_of_date`: a job parameter, by default the current UTC date, so a build and its reconciliation use the same day.
- A record the source deleted (`_is_deleted`) is not counted as a customer, policy, payment or claim. Lookups (a payment's or claim's policy type, a country's region) use every Silver row, deleted or not, because the payment or claim happened either way. Quarantined records are not in Silver, so they are in no Gold number.
- A row whose logical reference is missing from Silver (an orphan, §8.3) is left out of every metric that needs that reference, and the job counts it in its summary.
- Months are UTC months, stored as their first day. Money is `decimal(18,2)`, ratios are `decimal(10,4)` and day counts are `decimal(10,2)`.

**Shared terms**

| Term | Definition |
|---|---|
| Annual premium | `premium_amount ×` periods per year: `MONTHLY` 12, `QUARTERLY` 4, `ANNUAL` 1 |
| Active policy on a day *d* (Q1) | `status = 'ACTIVE'` and `start_date ≤ d ≤ end_date` |
| Coverage period | From `start_date` to `end_date`. A `LAPSED` or `CANCELLED` policy is covered until the day before it ended, taken as `date(updated_at) − 1 day` until `silver.policy_events` dates every transition (M4). A `PENDING` policy has no coverage. Coverage never runs past `as_of_date`. |
| Received payment | `status IN ('COMPLETED', 'REFUNDED')`, dated by `payment_date` (as in `monthly_revenue_v2`) |
| Processing days (Q4) | `closed_at − filed_at` in days, fractional |
| p50, p90 | Exact percentiles with linear interpolation between ranks |

**`gold.customer_360`** — one row per customer. Payments and claims are matched on their own `customer_id`.

| Column | Definition |
|---|---|
| `full_name` | `first_name` + a space + `last_name` |
| `email_masked` | The first character of the local part, `***`, then `@` and the domain (`j***@example.com`); null when there is no email |
| `region` | From `silver.country_region`; null when the country is unknown |
| `active_policy_count` | Active policies on `as_of_date` |
| `total_annual_premium` | Sum of the annual premium of those policies |
| `lifetime_paid` | Sum of `amount` of `COMPLETED` payments: money received and kept |
| `outstanding_amount` | Sum of `amount` of `PENDING` and `FAILED` payments |
| `overdue_amount` | The part of `outstanding_amount` that is overdue on `as_of_date` (Q5) |
| `claim_count`, `total_claimed` | The customer's claims, and the sum of their `claim_amount` |
| `last_payment_at` | The latest `payment_date` of a received payment |
| `is_active_customer` | `active_policy_count ≥ 1` (Q1) |

**`gold.claims_analytics`** — one row per filing month (`filed_month`), `policy_type` and `claim_type`. The policy type is the claim's policy's; a claim on an unknown policy is an orphan.

| Column | Definition |
|---|---|
| `claim_count`, `total_claimed` | Claims filed, and the sum of their `claim_amount` |
| `total_approved` | Sum of `approved_amount` (claims that have one) |
| `approval_rate` | Claims `APPROVED` or `PAID` ÷ claims decided (`APPROVED`, `PAID` or `REJECTED`); null when none is decided |
| `avg_processing_days`, `p50_processing_days`, `p90_processing_days` | Over the group's closed claims (Q4); null when none is closed |
| `open_claims` | The group's claims with no `closed_at` |

**`gold.policy_performance`** — one row per month and `policy_type`, from the first month with coverage to the month of `as_of_date`. Nothing dated after `as_of_date` counts: no later start, lapse or claim payment.

| Column | Definition |
|---|---|
| `active_policies` | Policies whose coverage period overlaps the month |
| `new_policies` | Policies whose `start_date` is in the month, `PENDING` ones excluded |
| `lapsed_policies` | `LAPSED` policies whose `date(updated_at)` is in the month |
| `premium_written` | Sum of the annual premium of the month's new policies |
| `premium_earned` | Sum over policies of annual premium × days of coverage in the month ÷ 365 |
| `claims_paid` | Sum of `approved_amount` of claims whose `PAID` event (`silver.claim_status_events`) is in the month |
| `loss_ratio` | `claims_paid ÷ premium_earned`; null when nothing was earned |

**`gold.payment_delinquency`** — one row per overdue payment on `as_of_date` (Q5), in the `as_of_date` partition; a run replaces only its own day.

| Column | Definition |
|---|---|
| `days_overdue` | `as_of_date − due_date`, in days |
| `aging_bucket` | `1-30`, `31-60`, `61-90` or `90+` |
| `policy_type` | The paid policy's type, looked up in every Silver policy, deleted or not (M6). Null on days published before the column existed |

**`gold.claim_outcomes`** (M6) — one row per claim in `claims_analytics`, with the same definitions (§2.1 Q3, Q4). It exists so a total over several `claims_analytics` rows can be computed correctly: an approval rate or a percentile of several rows is not the sum or average of theirs. `processing_days` is kept unrounded so a percentile over any set of claims matches `claims_analytics` exactly.

### 7.5 Performance work (Milestone 3 learning objectives, turned into deliverables)
- Explain plans saved for each Gold job in `docs/performance/`.
- Broadcast join for small dimensions (customers, policies) against payments.
- Handle skew if the generator produces skewed customers (AQE skew join).
- Tune shuffle partitions and use AQE.
- **Benchmark report:** Pandas vs PySpark on 1M / 10M / 50M payments. Record wall time, peak memory, hardware and configuration, and state where Pandas wins.

### 7.6 Data API service (Spring Boot, M6; ADR-022)

`data-api-service` makes Gold data usable by **applications**, not only by analysts writing SQL.

| Endpoint | Returns | Backed by |
|---|---|---|
| `GET /v1/customers/{id}/360` | One customer's Customer 360 record | `gold.customer_360` |
| `GET /v1/revenue/monthly?from=&to=&policyType=` | Monthly revenue series | `gold.monthly_revenue_v2` |
| `GET /v1/claims/analytics?month=&policyType=` | Claims KPIs | `gold.claims_analytics` |
| `GET /v1/delinquency?asOf=&bucket=&page=` | Overdue payments, paged | `gold.payment_delinquency` |
| `GET /v1/datasets` | Catalogue of Gold datasets: description, owner, freshness, version | Iceberg catalog + `platform_meta` |
| `GET /v1/platform/*` | Pipeline runs, DQ results, streaming lag, alerts (dashboard backend) | `platform_meta`, Airflow REST API, Prometheus HTTP API |

**Design rules**
- **Read-only.** It queries Trino over JDBC with a read-only Trino user restricted to Gold, plus `platform_meta`. It never writes to the lake.
- **Every response carries data freshness** (`asOf`, the Gold snapshot ID and the last successful publish time), so callers know how current the data is.
- **Security:**
  - Spring Security with API keys mapped to roles.
  - `analyst` sees masked PII, which is the Gold default.
  - `support_agent` may see the unmasked email in `/360`, which is read from Silver through a separate, audited query.
  - Every PII access is logged.
- **Performance:**
  - Responses are cached (Caffeine) with a TTL aligned to the Gold refresh schedule.
  - The cache is invalidated when a new Gold snapshot is published.
  - Target: `/360` p95 < 300 ms on a warm cache and < 2 s on a cold one (Trino), measured and reported.
- **Failure:** if Trino is unavailable, the service returns cached data with a `Warning: stale` header where possible, or `503`. It never returns partial results.
- **Contract:** `contracts/data-api/data-api-v1.yaml` (OpenAPI 3.1). The dashboard frontend wrote it first, on sample data; from M6 the copy here is the original, and the service must match it.

**As built (M6)** — `services/data-api-service`, package `com.nexus.datalake.dataapi`, in the `query` profile on port 8080.

| Endpoint | Answer | Read from |
|---|---|---|
| `GET /v1/platform/summary` | Run counts for 24 h and the last failure, the last Gold publish, dataset and stream counts, quarantine by status | `platform_meta`, Trino, Kafka Connect |
| `GET /v1/platform/runs`, `/runs/{runId}` | Bronze batches and Silver runs in one list, filtered, sorted, paged; one run with its rule results | `batch_runs`, `silver_runs`, `dq_results` |
| `GET /v1/platform/quality` | Each entity's latest Silver run's rule results, quarantine counts, the DQ gate per entity | `dq_results`, `silver_runs`, `silver.quarantine_*` |
| `GET /v1/platform/streams` | Per stream: connector state and the age of the last Bronze commit | Kafka Connect REST, `bronze.*$snapshots` |
| `GET /v1/datasets`, `/datasets/{name}` | The Gold catalogue: meaning, owner, version, status, freshness, row count, exclusions, columns | `catalogue/gold.json`, Iceberg snapshots, `gold_publishes` |
| `GET /v1/revenue/monthly`, `/claims/analytics`, `/delinquency`, `/customers/{id}/360` | Q1–Q5, with totals made by the API | Gold, plus `claim_outcomes` for claims totals |

- **Freshness.** A Gold answer carries its table's current snapshot: id, commit time and the as-of date `build.py` writes into the snapshot summary. It is **stale** when served from the fallback (below) or when the snapshot is older than 48 hours (two daily publishes); a stale answer carries `Warning: stale`. Platform answers are read live, so they are never stale; they carry today's date and the last Gold publish time. A dataset is `FRESH`, `STALE` (older than 48 hours) or `NEVER_PUBLISHED` (no table yet).
- **Cache.** Gold answers are cached for 24 hours, keyed by the question. Every minute a watcher reads each Gold table's current snapshot id, in one query, and evicts the answers built from a table whose snapshot changed. It first runs at start, and every 10 seconds while Trino is unreachable. When Trino answers for the first time, or again after an outage, the service builds the platform summary once, so the slow first queries of a cold Trino (up to 18 s) are not paid by a reader. Platform answers are not cached.
- **Failure.** Each Gold answer is also kept as a "last good" copy with no expiry. If Trino fails, that copy is served, marked stale; with no copy, the answer is `503` (`UPSTREAM_UNAVAILABLE`), never a partial answer. The service starts and stays ready without Trino. A query to a stopped Trino gives up after 4 s (the driver's HTTP timeout, 30 s by default), and the container's DNS rejects a stopped service's name in 1 s (Docker's DNS took 7 s).
- **Errors** are RFC 9457 `problem+json` with a stable `type`, the service's `code` (`BAD_FILTER`, `NO_SNAPSHOT`, `RUN_NOT_FOUND`, `DATASET_NOT_FOUND`, `CUSTOMER_NOT_FOUND`, `NOT_PUBLISHED`, `UPSTREAM_UNAVAILABLE`) and, for a `400`, the `field` at fault. A run's `errorCode` is the exception name in the recorded error, in UPPER_SNAKE case (`ConnectionError: ...` → `CONNECTION_ERROR`); the full text stays in `error`.
- **Delinquency** answers the latest snapshot day at or before `asOf` (`404 NO_SNAPSHOT` if none). Its totals are the whole day's, whatever the filters.
- **Claims totals** are recomputed from `gold.claim_outcomes` with the same definitions: rate = approved ÷ decided (4 places), average and linear-interpolated p50/p90 of processing days (2 places), half-up rounding as Spark casts.
- **Catalogue.** A column's meaning is written once, in `docs/data-dictionary/gold.md`. `scripts/build_dataset_catalogue.py` turns it into the service's `catalogue/gold.json`, and a unit test fails when the two differ.
- **Streams.** A stream is as healthy as its worst check: the connector (`DOWN` if Kafka Connect does not answer or the connector failed) and the last Bronze commit (`DEGRADED` after 15 minutes without one: idle or stalled). Kafka Connect is read every 30 seconds in the background, never during a request; until the first read, the connector check is `DEGRADED`, "not checked yet". Consumer lag is read from Prometheus (`edl_stream_lag_events`) every 30 seconds in the background, never during a request; it is null while Prometheus or the metric is unavailable. A stream whose Bronze table does not exist yet (its job never started) has no commits: `DEGRADED`, not an error. Before 2026-12-22 the missing table made the platform summary and `/streams` a `503`; the E2E suite found it.
- **PII.** Only `support_agent` gets the unmasked `email` in `/360`. It is read on every request, never cached, as the Trino user `data-api-pii`. Every `/360` read, masked or not, goes to the audit logger `com.nexus.datalake.dataapi.audit` with the role, the customer id and whether the email was shown.
- **Tests.** Unit tests cover the domain rules, the services, the web layer (roles, `Warning`, problems) and every answer's field names against the contract; `DataApiIT` runs the SQL against a real `platform_meta` with Trino unreachable. Domain and service line coverage: 98%. `tests/integration/data_api/test_contract.py` validates the running service's answers, values and formats included, against the contract's schemas. `CustomerAuditTest` captures the audit logger: one event per `/360` read, cached or not, refused or not, with the role, the customer, the outcome and whether the email was shown, and never the email itself. `tests/e2e/test_data_api.py` runs in the E2E suite (§14) against the real service on a fresh cache: `/360` p95 cold and warm against the targets; every GET endpoint with the `analyst` key, checked for any `email`, `phone`, `dateOfBirth` or `addressLine` field, any value from `silver.customers` and any unmasked address; the `support_agent` email equal to Silver's; Trino refusing the PII columns to `data-api` and `data-api-pii` (except `email` to the latter); and every `/360` read of the test in the container's audit log.
- **Measured (2026-12-17, laptop, 9,931 customers):** `/360` p95 **682 ms cold** (each customer's first read, from Trino) and **11 ms warm**, against targets of 2 s and 300 ms. The service used 174 MiB of its 384 MiB limit. With Trino stopped, cached answers were still served, a new question was a `503` and the run history still answered. The API's claims totals for a type with one claim type in a month equalled Spark's `claims_analytics` row in all 31 such cases. With the dashboard connected, every page answered from the service and one number per business page matched Trino to the cent. The platform summary took 1.5 s on the first visit after a fresh start (18.8 s before the warm-up), and with Trino stopped its `503` came in 1 s (8 to 30 s before).
- **Measured in the E2E suite (2026-12-22, laptop, 9,870 customers, 200 of them read):** `/360` p95 **465 ms cold** (p50 257 ms, max 838 ms) and **9.8 ms warm** (p50 6.2 ms, max 24.7 ms). The `analyst` key got no personal value in 227 answers (every GET endpoint, all delinquency pages, 200 Customer 360s, 196 of them with an email); all 651 `/360` reads were in the audit log. The suite prints these figures on every run.

---

## 8. Data quality

### 8.1 Framework
Rules are declared in YAML (`data-quality/rules/<entity>.yaml`) and run by a small PySpark rule engine in `processing/common/dq/` (ADR-009). Each rule has an `id`, `entity`, `expression` or check type, `severity` (`error` → quarantine, `warn` → flag and count) and `description`.

Check types as built: `not_null`, `regex` and `expr` judge one row and can quarantine it. `unique` and `exists_in` judge a value against other rows or a reference table; they are **counted and reported, never quarantined**. A counted check can take a `where` condition that limits the rows it looks at (CUS-005 uses `where: NOT _is_deleted`), and a null key is never a duplicate of another null.

Example:

```yaml
- id: CUS-002
  entity: customers
  check: regex
  column: email
  pattern: '^[^@\s]+@[^@\s]+\.[^@\s]+$'
  allow_null: true
  severity: error
  description: Email must be a valid address after normalization
```

### 8.2 Initial rule catalog

| ID | Entity | Rule | Severity |
|---|---|---|---|
| CUS-001 | customers | `customer_id`, `first_name`, `last_name`, `registration_date` not null | error |
| CUS-002 | customers | Email valid format (after trim + lowercase), when present | error |
| CUS-003 | customers | Age at `registration_date` between 18 and 110; `date_of_birth` not in the future | error |
| CUS-004 | customers | `country_code` in the ISO 3166 list | warn |
| CUS-005 | customers | Email unique among non-deleted customers | warn |
| POL-001 | policies | `premium_amount > 0` | error |
| POL-002 | policies | `end_date >= start_date` | error |
| POL-003 | policies | `policy_type`, `status`, `billing_frequency` in the allowed enums | error |
| POL-004 | policies | `customer_id` exists in `silver.customers` | warn (orphan rule, Section 8.3) |
| PAY-001 | payments | `amount > 0` | error |
| PAY-002 | payments | `currency = 'USD'` | error |
| PAY-003 | payments | `payment_date` not null when `status = 'COMPLETED'` | error |
| PAY-004 | payments | `policy_id` exists in `silver.policies` | warn (orphan rule) |
| CLM-001 | claims | `claim_amount > 0` | error |
| CLM-002 | claims | `approved_amount <= claim_amount`, when present | error |
| CLM-003 | claims | `incident_date <= filed_at` | error |
| CLM-004 | claims | `status_history` is a valid lifecycle sequence | warn |
| EVT-001 | policy_events | `event_id` unique (duplicates dropped and counted, not quarantined) | warn |
| EVT-002 | policy_events | `event_type` + `event_version` known to the contract; payload matches that version's schema | error |
| EVT-003 | policy_events | Transition is valid for the policy state machine (`oldStatus → newStatus`) | warn |
| EXT-001 | external files | Header and column types match the dataset contract (whole file rejected otherwise) | error |
| EXT-002 | country_region | `country_code` unique and in ISO 3166 | error |
| ALL-001 | all | Record conforms to the contract types (castable) | error |

### 8.3 Cross-system orphans
Because the sources are independent and arrive at different times, a policy can legitimately reach the lake before its customer. Orphan rules are therefore `warn` and work as follows:
1. Load the record into Silver with `_dq_orphan = true`.
2. Re-check flagged records on every run.
3. If a record is still orphaned after **24 h**, raise it to the DQ report and an alert. It is never deleted.

### 8.4 Quarantine record format

| Column | Description |
|---|---|
| `_record_id`, `_batch_id`, `_source_system`, `_source_entity` | Lineage |
| `record` | The original record as JSON |
| `failed_rules` | `ARRAY<STRING>` of rule IDs |
| `failure_reasons` | `ARRAY<STRING>`, human-readable |
| `quarantined_at` | Timestamp |
| `resolution_status` | `OPEN`, `FIXED_AT_SOURCE`, `ACCEPTED`, `IGNORED` |

If a corrected version of the record arrives from the source later, with a higher `_source_version`, it passes DQ, enters Silver, and the quarantine row is marked `FIXED_AT_SOURCE`.

### 8.5 DQ gate (circuit breaker)
For each batch and entity: if the `error`-severity rejection rate is **> 5%** (configurable), the run **fails before Gold publishes** and an alert fires. This prevents a broken source from publishing misleading business numbers.

### 8.6 DQ outputs
- `platform_meta.dq_results`: one row per (run, rule) with pass and fail counts.
- Prometheus metrics (Section 12).
- A Grafana "Data Quality" dashboard showing valid %, duplicate %, missing required %, rejected count and the top failing rules. This matches the dashboard example in project.md.

---

## 9. Orchestration

### 9.1 DAGs

| DAG | Schedule | Tasks |
|---|---|---|
| `ingest_crm_customers` | Hourly | extract → land Bronze → register batch |
| `ingest_policy_policies` | Hourly | same |
| `ingest_claims` | Hourly | same (M1: directly from MongoDB; from M2: through the Claims API with paging, rate-limit handling and resumable cursor) |
| `ingest_payments_batch` | Hourly (**M1–M3 only**, disabled at M4) | same |
| `ingest_external_files` | Every 15 min (sensor on the landing zone) | detect new files → checksum dedupe → validate → land in Bronze → archive or reject |
| `build_silver` | Triggered by Bronze assets (data-aware scheduling) | per entity: transform → DQ → merge → quarantine |
| `publish_gold` | Daily 02:00 UTC | wait for Silver freshness → build Gold → DQ gate → publish → reconciliation checks |
| `lake_maintenance` | Daily 04:00 UTC | compaction, expire snapshots, orphan files, clean staging |
| `streaming_healthcheck` | Every 5 min | for both streams (`stream_payments_cdc`, `stream_policy_events`): check the last progress time, connector status and consumer lag; alert or restart |
| `backfill_entity` | Manual, parameterized | re-ingest or rebuild for a given entity and time window |

### 9.2 Dependencies
- Gold never runs on stale Silver. `publish_gold` checks that every input's `_last_updated_at` is within its freshness SLA. If not, it fails loudly instead of publishing partial numbers.
- Failure of an upstream extraction blocks only its downstream tasks, not unrelated entities.

### 9.3 Retry and timeout policy

| Task type | Retries | Backoff | Timeout |
|---|---|---|---|
| Source extraction | 3 | Exponential, starting at 1 min | 30 min |
| Spark batch job | 1 | 5 min | 60 min |
| DQ gate | 0 (a failure is a signal, not a transient error) | — | 10 min |
| Publish | 2 | 1 min | 15 min |

Every DAG has a duration expectation. Exceeding 2× its median duration raises a "slow pipeline" alert.

Spark jobs run one at a time across all DAGs, through an Airflow pool (`spark`, one slot): the `spark-runner` container has memory for one driver (§15.2).

### 9.4 Backfill and recovery
- A backfill is a normal run with an explicit window. It is safe because of deterministic `batch_id`s and `MERGE` semantics.
- Recovery procedures are documented as runbooks in `docs/runbooks/` (Section 10.2).

---

## 10. Reliability, idempotency and failure handling

### 10.1 Idempotency guarantees

| Stage | Mechanism |
|---|---|
| Batch → Bronze | Deterministic `batch_id`; staging, then commit; the watermark moves only after commit |
| CDC → Bronze | Spark checkpoint plus an Iceberg append tagged with the `edl.stream-epoch` snapshot property; epochs already committed are skipped (§5.2) |
| Bronze → Silver | `MERGE` guarded by `_source_version` |
| Silver → Gold | Full recompute of affected partitions, `INSERT OVERWRITE` in one Iceberg commit |

**Acceptance test:** running any pipeline twice over the same window leaves row counts and a content checksum (sum of hashes of all rows) unchanged in Silver and Gold.

### 10.2 Failure scenarios

| # | Scenario | Detection | Expected behaviour | Recovery | Runbook |
|---|---|---|---|---|---|
| F1 | Source DB unavailable | Extraction connection error | Retries with backoff; the task fails after the retries; the watermark is unchanged | Automatic on the next run; no data loss | `rb-source-down.md` |
| F2 | Kafka broker down | Connect task errors; streaming query stalls | Debezium pauses; **the Postgres replication slot retains WAL** | Restart the broker; the connector resumes from its stored offsets | `rb-kafka-down.md` |
| F3 | Debezium connector down for a long time | Replication slot lag metric | WAL grows on the payment DB (risk of disk exhaustion) | Alert at > 1 GB retained WAL; restart the connector; last resort is to drop the slot and re-snapshot | `rb-replication-slot.md` |
| F4 | Spark streaming job crash | Health-check DAG; no progress for > 5 min | No data loss; Kafka keeps the events | Restart; resumes from the checkpoint; idempotent `MERGE` | `rb-streaming-restart.md` |
| F5 | Spark batch job crash mid-write | Task failure | Iceberg commit never happens, so readers see the previous snapshot | Airflow retry | `rb-batch-failure.md` |
| F6 | Duplicate messages | — | Removed by `_record_id` and the version guard | None needed | — |
| F7 | Malformed CDC event | Parse failure | Sent to the DLQ; the stream continues | Inspect the DLQ; fix; replay with `replay_dlq` | `rb-dlq.md` |
| F8 | Schema change at the source | Contract-drift check before each table batch (Section 11) | Additive: the batch goes on, alert. Breaking: that entity's extraction halts before Bronze, so its Silver gets nothing new; the watermark holds | Update the contract; the next run reads the held window | `rb-schema-change.md` |
| F9 | Storage near capacity | Disk usage metric (`edl:object_storage_used_ratio`) | Alert at 80% (`StorageHigh`). At about 95% the object store stops taking writes (SeaweedFS `-volume.minFreeSpace=5`, checked on a timer: in the M6 test a fast burst reached 99.7% first); a batch then fails without committing and its watermark holds; stored data stays readable | Delete what retention allows, then reclaim the space (SeaweedFS vacuum); rerun | `rb-storage.md` |
| F10 | Bad transformation logic deployed | Reconciliation or DQ failure | Gold gate blocks the publish | Roll back the code; Iceberg rollback to the previous snapshot; rebuild from Bronze | `rb-rollback.md` |
| F11 | Claims API slow or rate-limiting (`429`, latency) | Extractor metrics: retries, wait time | Extractor honours `Retry-After`, backs off and resumes from the stored cursor; the batch is slower but complete | Automatic; alert only if the batch misses its SLA | `rb-source-api.md` |
| F12 | `policy-service` crashes right after committing a policy change | — | The outbox row was committed in the same transaction, so Debezium still publishes the event: nothing is lost. A rolled-back transaction produces no event. | Automatic | `rb-outbox.md` |
| F13 | Trino unavailable while the Data API is serving | Data API health and error metrics | Serves cached data marked stale, or `503`; never partial results | Restart Trino; the cache refreshes on the next request | `rb-data-api.md` |

Each scenario gets an **automated or scripted chaos test** in M6 (for example `docker stop kafka`, a mid-batch kill, or the services' `chaos` profile for F1 and F11), and its outcome is documented.

---

## 11. Schema evolution

| Change at source | Bronze | Silver | Alert |
|---|---|---|---|
| New optional column or field | Tables: not landed until the contract maps it (the extractor selects contract columns), then a window replay of the extractor. Mongo: landed in `_raw_document` | Ignored until the contract maps it; then Iceberg `ADD COLUMN` and a backfill | Info: `SchemaDriftUnmappedColumn` |
| Column removed | Optional: landed as NULL. Required (non-nullable, key or watermark): the batch **halts** before Bronze, FAILED, watermark unchanged | Gets nothing new while halted | Critical: `SchemaDriftBreaking` |
| Type widened (e.g. INT → BIGINT, or a decimal's precision with the same scale) | Landed under the contract type; a value that no longer fits fails the batch safely | Iceberg supports type promotion; contract bump | Warning: `SchemaDriftCompatibleType` |
| Type changed incompatibly / renamed | The batch **halts** before Bronze (a rename shows as removed plus added) | Gets nothing new while halted | Critical: `SchemaDriftBreaking` |
| New API version (built: `customer-service` `/v2`, strict email validation) | None for customers: the lake extracts them from `crm_db`, not through the API. v1 keeps working, is marked deprecated in OpenAPI, and sends `Deprecation`, `Sunset` and `Link` headers (`nexus.api.deprecation.*`: deprecated 2026-12-21, sunset 2027-06-30). Nothing switches off at the sunset date | Move API callers to v2 (`docs/runbooks/rb-api-deprecation.md`). For a source extracted through its API (claims), the extractor stays on the old version until its contract is upgraded | Info: `DeprecatedApiVersionInUse` (§12.2) |
| New outbox event version (`event_version` 2) | Landed (payload stored as-is) | Consumers handle every version listed in the contract; unknown versions fail `EVT-002` and are quarantined | Warning |

Flyway migrations in the services are the **origin** of source schema changes. A migration that changes a column the lake reads must be accompanied by a contract update in the same pull request. A CI check compares the Flyway schema with `contracts/` and fails on a mismatch.

Contracts (`contracts/*.yaml`) carry a version. Every Bronze record stores `_contract_version`. **Drift check (as built in M6):** before each batch of a PostgreSQL table source, the extractor compares the table's `information_schema.columns` with the contract (`ingestion/drift.py`) and pushes `edl_schema_drift_columns{source, entity, change}` (zeros included, so the alerts clear). A breaking change stops the batch before anything is written, so Bronze never holds rows that do not match the `_contract_version` they carry, and nothing is lost: the source still has the rows, and the next run after the contract update reads the held window. Document sources (claims) are not checked by it; their drift lands in `_raw_document` and the live claims contract test samples documents. Found missing by the M6 F8 plan; tested live by the F8 chaos test (`rb-schema-change.md`).

### 11.1 Contract files (as built in M1)

One file per source entity, `contracts/<source>/<entity>.yaml` (`crm/customers`, `policy/policies`, `payment/payments`, `claims/claims`), validated strictly by `ingestion.contracts`:
- Keys: `contract` (`<source>.<entity>`, must match the path), `version`, `source_system`, `source_entity`, `description`, `primary_key`, `watermark` (a non-null `timestamp` column), `columns`, and `promoted` for document sources. Each column has `name`, `type` (`bigint`, `integer`, `string`, `boolean`, `decimal`, `date`, `timestamp`, `json`), `nullable` (default true) and `description`; a `decimal` also has `precision` and `scale`. Unknown keys are errors.
- **`version` is an integer**, the contract's major version, and is what `_contract_version` stores. It goes up on a breaking change (the Critical and Warning rows above). Additive drift that the contract does not describe, such as a new optional document field, does not change it.
- Names starting with `_` belong to the Bronze metadata (§6.3) and `_raw_document`; the only exception is MongoDB's `_id`.
- **`promoted`** (document sources only) lists the keys that become Bronze columns. It must include the primary key and the watermark. All other columns describe what the document is expected to contain, for the drift checks and for Silver.
- A live test checks every Postgres contract against `information_schema` (column, type, precision and scale, and `NOT NULL` where the contract says non-null), and the claims contract against sampled documents.
- **`kind`** (`table`, `document` or `file`; optional, default `table`) arrives in M2 for the external source. A `file` contract (`contracts/external/country_region.yaml`) has no `watermark` and no `promoted`, and the file ingestion job validates delivered files against it (§5.5). `is_file` and `is_document` are how the jobs tell the three kinds apart.

---

## 12. Observability

### 12.1 Metrics

| Metric (Prometheus) | Type | Labels | Source |
|---|---|---|---|
| `edl_ingest_records_last_run` | gauge | source, entity | Extractors and file ingestion (last run, via Pushgateway) |
| `edl_ingest_bytes_last_run` | gauge | source, entity | Extractors and file ingestion (last run, via Pushgateway) |
| `edl_batch_duration_seconds` | gauge | pipeline, stage | Extractors, file ingestion, Spark jobs (last run, via Pushgateway) |
| `edl_pipeline_last_success_timestamp` | gauge | pipeline | All pipelines (via Pushgateway); used for freshness alerts |
| `edl_dq_records_last_run` | gauge | entity, rule_id, outcome (`passed`, `failed`), severity (`error`, `warn`) | DQ engine (last run, via Pushgateway) |
| `edl_quarantine_open` | gauge | entity | DQ engine (via Pushgateway) |
| `edl_schema_drift_columns` | gauge | source, entity, change (`added`, `compatible`, `removed`, `changed`) | Extractor drift check before each table batch (last run, zeros included, via Pushgateway; §11) |
| `edl_stream_event_latency_seconds` | summary | stream | Streaming job: `ingested_at − source ts_ms` of the last micro-batch (p50, p95, count, sum, via Pushgateway) |
| `edl_stream_lag_events` | gauge | stream | Spark streaming jobs: Kafka source progress `maxOffsetsBehindLatest` (via Pushgateway) |
| `edl_stream_last_progress_timestamp` | gauge | stream | Spark streaming jobs: time of the last progress report, or of the last idle report while there is no new data (via Pushgateway). Spark 3.5+ reports an idle query through `onQueryIdle`, not a progress event, so an idle stream also pushes this, with lag 0; otherwise `StreamingStalled` would fire on a quiet but healthy stream (found by the M6 F4 chaos test) |
| `kafka_consumergroup_lag` | gauge | topic, group | kafka-exporter |
| `pg_replication_slots_*` | gauge | slot | postgres_exporter |
| Spark executor / task failures | — | — | Spark PrometheusServlet |
| Airflow DAG and task metrics | — | — | Airflow StatsD → statsd-exporter |
| `SeaweedFS_volumeServer_resource` | gauge | name (data directory), type (`all`, `used`, `free`, `avail`) | SeaweedFS `-metricsPort=9324`, scraped by Prometheus inside the Docker network. The recording rule `edl:object_storage_used_ratio` (`used / all`) is the backend-neutral form the alert uses |
| `http_server_requests_seconds` | timer (`_count`, `_sum`, `_max`) | service, uri, status | Spring Boot services (Micrometer; no histogram buckets by default) |
| `hikaricp_connections_*`, `jvm_memory_*`, `jvm_gc_*` | gauge | service | Spring Boot services |
| `edl_outbox_events_total` | counter | event_type | `policy-service` |
| `edl_api_extract_retries_last_run` | gauge | source, reason (`429`, `5xx`, `timeout`, `connection`) | Claims extractor (last run, via Pushgateway) |
| `edl_data_api_cache_hit_ratio` | gauge | endpoint | `data-api-service` |

Batch jobs push through Pushgateway, which keeps the last value of a group and replaces the whole group on each push. They therefore push last-run gauges (records, bytes, duration, last success time) instead of cumulative counters or histograms; a counter or histogram rebuilt by every short-lived process would reset or add up wrongly. Freshness alerts use `edl_pipeline_last_success_timestamp`, so a failed run lets the age grow instead of looking like success. The Data API reads `edl_stream_lag_events` from Prometheus in the background for `consumerLagEvents`.

### 12.2 Alerts (Alertmanager)

Rules live in `infrastructure/monitoring/prometheus/rules/edl-alerts.yml`; tests in `infrastructure/monitoring/prometheus/tests/edl-alerts.test.yml` (`promtool test rules`). Alertmanager's default receiver is a null receiver: alerts show in its UI only (a chat webhook is optional, Q8).

| Alert | Condition (as built) | Severity |
|---|---|---|
| `PipelineStale` | `time() − edl_pipeline_last_success_timestamp > 2 × schedule`, by class: `extract.*` and `silver.*` 2 h, `external.*` 30 min, `gold.*` and `maintenance.*` 48 h; `stream.*` excluded. Guard: `increase(airflow_scheduler_heartbeat[5m]) > 0` (the counter must move; statsd-exporter keeps old values) | critical |
| `ConsumerLagHigh` | `edl_stream_lag_events > 10000` for 5 min, guarded by `time() − edl_stream_last_progress_timestamp < 300`. Spark streams set no Kafka consumer group, so `kafka_consumergroup_lag` has no series for them | warning |
| `StreamingStalled` | `time() − edl_stream_last_progress_timestamp > 300` for 5 min, guarded by `kafka_brokers > 0` (Kafka up = `streaming` profile on) | critical |
| `ReplicationSlotWALHigh` | `pg_replication_slots_pg_wal_lsn_diff > 1e9` for 5 min | critical |
| `SchemaDriftBreaking` | `edl_schema_drift_columns{change=~"removed|changed"} > 0` per source and entity, pushed by the extractor before each table batch (§11) | critical |
| `SchemaDriftCompatibleType` | `edl_schema_drift_columns{change="compatible"} > 0` | warning |
| `SchemaDriftUnmappedColumn` | `edl_schema_drift_columns{change="added"} > 0` | info |
| `DQErrorRateHigh` | error-severity rejection rate per entity > 5% in the last pushed batch (`edl_dq_records_last_run` with the new `severity` label), guarded by `push_time_seconds{job="edl_dq"}` under 2 h | critical |
| `PipelineSlow` | `edl_batch_duration_seconds > 2 × quantile_over_time(0.5, ... [7d])` (`stage!="stream"`), silent until the series existed 7 days ago. Time-weighted approximation: the Pushgateway gauge holds the last value between runs | warning |
| `SourceServiceDown` | `up{job="spring-boot"} == 0` for 5 min while a sibling in `apps` (`customer`, `policy`, `payment`, `claims`) is up. 5 min, not 2 min: startup on the 6 GiB laptop can take longer | critical |
| `DataApiDown` | `up{service="data-api-service"} == 0` for 5 min while `max_over_time(up[12h]) == 1`: "down; it was up within the last 12 h". Its own alert, because `data-api-service` has no sibling in `query` | critical |
| `ServiceErrorRateHigh` | 5xx share of `http_server_requests_seconds_count` > 5% for 5 min per service, while the service is up and has traffic | warning |
| `JvmMemoryHigh` | `jvm_memory_used_bytes / jvm_memory_max_bytes` (area heap) > 90% for 10 min per service | warning |
| `StorageHigh` | `edl:object_storage_used_ratio > 0.8` for 5 min (built in M6 for F9) | warning |
| `DeprecatedApiVersionInUse` | `increase(http_server_requests_seconds_count[15m]) > 0` for `customer-service` and `uri=~"/v1/customers.*"`. Not counted: calls refused with 401/403 (no `uri` label), and possibly the first call after a service start | info |

**Gaps (no rule yet; no real metric):**
- `OrphansAging` — no orphan-age metric. Smallest fix: push `edl_orphans_older_than_24h{entity}` from the Silver loader and stream jobs.
- `DataApiLatencyHigh` — `http_server_requests_seconds_bucket` does not exist: Micrometer exports count, sum and max only. Smallest fix: enable `percentiles-histogram` (or SLO buckets) for `http.server.requests` in `data-api-service` and rebuild its image.
- Readiness down while running — Prometheus scrapes only `up`; a running service that reports readiness DOWN is not detected. Smallest fix: a Micrometer gauge from `ApplicationAvailability` in `services/common`.

Alert delivery in dev: Grafana / Alertmanager UI (null receiver). A chat webhook is optional (Q8).

### 12.3 Logging
Structured JSON logs carrying `pipeline`, `batch_id`, `entity` and `run_id` on every line, so a batch can be traced end to end.

**As built (M6).** The Java services write ECS JSON with a `traceId` (§4.7). The Python jobs write one JSON object per log line through `ingestion/logs.py` (standard library only):

- **Fields.** `timestamp` (UTC), `level`, `logger`, `event` or `message`, `pipeline`, `batch_id`, `entity`, `run_id` and `pipeline_run_id`. A field that does not apply is `null`. An exception stays inside its line.
- **Ids.** `pipeline_run_id` is the Airflow run id, or `null` on host runs and streams. `run_id` is the job's own run: the Airflow run id for extract, external files and Gold, the Silver run id for Silver, the micro-batch id for streams, and `null` for maintenance.
- **Tracing a batch.** A Silver line lists its `batch_ids`, so extract → Silver is an exact link. Gold reads whole Silver tables and records no batch ids, so Silver → Gold is only the next publish after the Silver run.
- **Output.** Batch jobs log on stderr, which ends up in the Airflow task log; streams log on stdout. Command results printed on stdout are not log lines. Only the `ingestion` and `processing` loggers are at `INFO`; the rest stay at `WARNING`.
- **Masking.** Credentials, email addresses and PostgreSQL `DETAIL`/`CONTEXT` lines are removed from log lines. Command results and the `error` columns in `platform_meta` keep the raw text.

Runbook: `docs/runbooks/rb-logging.md`. Reading the lines from a real Airflow task log is not checked live yet.

### 12.4 Grafana dashboards
1. Platform overview
2. Ingestion
3. Streaming / CDC
4. Data quality
5. Spark jobs
6. Infrastructure
7. Applications (Spring Boot services: traffic, latency, errors, JVM)

**As built (M6).** The seven dashboards are JSON files in `infrastructure/monitoring/grafana/dashboards/` (`01-platform-overview.json` … `07-applications.json`), provisioned read-only into folder **EDL**, datasource uid `prometheus`. Template variables: `$pipeline`, `$entity`, `$stream`, `$service` (multi, default All). Panels use only metrics that exist in §12.1 or the exporters and Spring Boot Actuator (`up`, `ALERTS`, `push_time_seconds`, `pg_*`, `kafka_*`, `airflow_scheduler_heartbeat`, `process_resident_memory_bytes`, `prometheus_tsdb_*`).

- **Platform overview:** firing alerts from `ALERTS{alertstate="firing"}`, targets by job as `sum by (job) (up)` and `count by (job) (up)` (not a percentage: off profiles show as down), pipeline freshness age, last batch duration, guarded stream lag / average latency / events, DQ error rejection rate.
- **Old Pushgateway values:** batch and stream panels show ages (`time() − edl_pipeline_last_success_timestamp`, `time() − push_time_seconds`); stream lag, event latency and events in last batch are shown only while `time() − edl_stream_last_progress_timestamp < 300`, while the last-progress-age panel is not guarded. Off profiles show a "No data" message and a note at the top of the dashboard.
- **Latency:** average (`sum / count`) and max only, labelled average, not p95.
- **Data quality:** the error rejection rate panel uses the same error-severity ratio and 2 h `push_time_seconds` guard as `DQErrorRateHigh`, with the 5% threshold. 5xx share and heap panels use the same formulas as `ServiceErrorRateHigh` and `JvmMemoryHigh`.
- **Spark jobs:** one last-batch-duration panel for all stages; no Spark internal metrics.
- **Infrastructure:** besides the exporters and Prometheus itself, an *Object storage used (SeaweedFS)* panel shows `edl:object_storage_used_ratio`, orange at 80% (the `StorageHigh` threshold) and red at 95% (writes refused).
- **Check:** `uv run python scripts/check_dashboards.py` validates the JSON, datasource uid and runs every panel PromQL expression against the Prometheus API; queries with no data are listed (not an error). All seven load in EDL with no provisioning errors (checked live against Prometheus with pushed test samples, removed afterwards).

**Gaps:** no container CPU/memory panels (no cAdvisor or node-exporter; not added), no p95 latency (no histogram buckets; fix in §12.2), no Spark executor/task metrics (no Spark scrape target), no Airflow DAG/task panels (only `airflow_scheduler_heartbeat` verified; orchestration is off), no orphan-age panel (same as the §12.2 gap), and no readiness-DOWN panel (Prometheus sees only scrape `up`).

### 12.5 Management dashboard (about 10% of effort)
An engineer-facing web UI that reads **only real data** from Prometheus, `platform_meta`, the Iceberg catalog and the Airflow REST API, with these pages:
- Overview
- Pipelines
- Data Lake Explorer
- Data Quality
- Streaming
- Query

**Backend:** `data-api-service` (§7.6, `/v1/platform/*` and `/v1/datasets`). It is built in M6 regardless, so the dashboard needs no separate backend.

**Frontend:** a thin Next.js (React) app in its own repository, `Nexus-Data-Platform-Frontend`, built first on sample data and connected to `data-api-service` in M6. The owner's decisions of 2026-12-16 are in that repository's `docs/PLAN.md`:
- No login. The site's server holds the `analyst` key, so personal data is always masked.
- No Query page: the Data API has no SQL endpoint, and Trino covers that need.
- Version 1 has eight pages: Overview, Pipelines, Quality, Datasets, Revenue, Claims, Overdue and Customer. Streaming and Policies come later, if there is time.

---

## 13. Security

| Concern | Control |
|---|---|
| Secrets | `.env` (git-ignored) plus a committed `.env.example`; no secrets in code, DAGs or compose files. Azure phase: Key Vault and Managed Identity. |
| Source DB access | Three roles per PostgreSQL source (§15.4.5): `<db>_owner` owns the schema and is used **only by Flyway**; the service connects as `<db>_app` (DML only, no DDL); the data platform uses `<db>_extract` (SELECT only, sessions read-only by default). MongoDB: `claims_app` (readWrite) and `claims_extract` (read), both limited to `claims_db`. The maintenance databases are superuser-only. The Debezium user has `REPLICATION` plus `SELECT` on `payments` (payment DB) and `outbox` (policy DB) only. The generator's legacy import path writes as `<db>_app` / `claims_app`; its read-only commands use the `_extract` roles (§4.6.8). The Postgres exporters connect with a read-only `monitor` role (`pg_monitor`, `default_transaction_read_only = on`) created in `policy_db` and `payment_db` only; its passwords are `POLICY_DB_MONITOR_PASSWORD` and `PAYMENT_DB_MONITOR_PASSWORD` in `.env` (optional: without them the exporter reports `pg_up = 0`). |
| Service APIs | Write endpoints require a `simulator` API key; the Claims extraction API requires a separate `extractor` key with read-only scope. Admin and chaos endpoints are enabled only under the `chaos` profile and require an `admin` key. |
| Data API | Spring Security API keys → roles `analyst` and `support_agent`, sent as `X-API-Key` or `Authorization: ApiKey` (M6; the draft's `platform` role was dropped, since the dashboard reads with the analyst key). PII access is role-gated and audit-logged (§7.6). Trino uses file-based access control (`infrastructure/trino/rules.json`): the user `data-api` may read Gold, the quarantine counts (not the records) and the stream tables' snapshots; `data-api-pii` may read `silver.customers.customer_id` and `email` only. Trino has no login in this setup, so the rules guard against mistakes, not against someone who can reach the port. |
| Object storage | One bucket per layer, with **bucket-scoped** permissions per component, following the access matrix in §6.1 (ADR-024). The matrix is defined once in `infrastructure/storage/access-matrix.yaml` and generated into the active backend's format (SeaweedFS `s3.json` identities). Conformance item 8 (§15.4.1) tests every cell. |
| Public datasets | Licence and PII checked before first use and recorded in `docs/data-sources.md` with attribution. Raw downloads live in git-ignored `data/external/`. The Kaggle API token comes from the environment or `~/.kaggle/kaggle.json` and is never committed. |
| PII | Data is synthetic only. Silver keeps PII columns (`email`, `phone`, `date_of_birth`, `address_line`). Gold exposes only masked or derived values, such as `email_masked` and `age_band`. Access to Silver PII is restricted to the Spark role in Trino. |
| Network | All services on an internal Docker network; only UIs are exposed, on localhost. |
| Supply chain | Container images pinned by version and recorded in `infrastructure/VERSIONS.md`; Dependabot or Renovate in CI (this covers the "updates and patches" requirement). |

---

## 14. Testing strategy

| Level | Scope | Tools | Runs in |
|---|---|---|---|
| Unit | Pure functions: normalization, `_record_id`, watermark window math, DQ rule evaluation, Gold metric formulas | `pytest`, local `SparkSession` fixture, `chispa` for DataFrame equality | Every push (CI) |
| Unit (Java) | Service business rules: state machines, validation, outbox event creation, Data API masking and role checks | JUnit 5, Spring Boot slice tests | Every push (CI) |
| Contract | Generator output and extractor output conform to `contracts/*.yaml`. The Python Claims extractor is tested against the committed OpenAPI spec (consumer contract). Flyway schema matches `contracts/` (§11). | `pytest` + schema validation; OpenAPI validator | Every push |
| Service integration | Services against real PostgreSQL and MongoDB; the outbox row and the policy change commit or roll back together | Testcontainers (Java) | Pull requests |
| Integration | Extractor ↔ real Postgres, Mongo and object storage; Debezium → Kafka → streaming job → Silver | `testcontainers` or a compose test profile | Pull requests / nightly |
| End-to-end | Seed → ingest → Silver → Gold, then **reconcile Gold against an oracle query run directly on the sources** (e.g. monthly revenue to the cent) | `pytest` + compose | Nightly / before milestone sign-off |
| Data / DQ | DQ results match the generator's defect manifest (Section 4.6) | `pytest` | E2E suite |
| Generator realism | Generated data matches its profile within tolerance (§4.6.7); calibration is reproducible (same input file + mapping → same profile) | `pytest` | Every push (small sample) |
| File ingestion | Same file dropped twice → ingested once; malformed file → rejected with a reason, nothing landed | `pytest` + object storage | Pull requests |
| Idempotency | Run twice, compare counts and checksums | `pytest` | E2E suite |
| Chaos | Scenarios F1–F13 | Scripts in `tests/chaos/` plus the services' `chaos` profile | Manually per milestone, results documented |
| Performance | Benchmarks (Section 7.5) | Scripts in `benchmarks/` | Manually; reports committed |

**Coverage target:** ≥ 80% line coverage for `ingestion/` and `processing/common/`, and ≥ 70% for the services' domain and service layers (JaCoCo). Coverage of Spark job wiring is less important than coverage of the transformation functions.

**CI (GitHub Actions):** two jobs that run in parallel.
- **Python:** `ruff` lint and format, `mypy` (lenient), unit and contract tests.
- **Java:** `actions/setup-java` (Temurin 21, Maven cache). On every push: `./mvnw -B -ntp test`. On pull requests: `./mvnw -B -ntp verify`, which adds Testcontainers integration tests, the JaCoCo coverage check, OpenAPI export and diff against `contracts/`, and the Docker image build.

Both jobs run on every push. Python integration tests and the object-store conformance suite (§15.4.1, against SeaweedFS) run on pull requests.

**As built (M1), `.github/workflows/ci.yml`:** a run started by hand (**Run workflow**, `workflow_dispatch`) does the same as a pull request.

| Job | When | Steps |
|---|---|---|
| `python` | every push, pull request and manual run | Java 21; `uv sync --locked --group spark` (PySpark 4.1.4, M6); `ruff check`; `ruff format --check`; `mypy`; `scripts/check_storage_portability.py` (§15.4.1); `pytest` (unit and contract tests, the Spark ones on a local SparkSession) with a coverage report; coverage gate ≥ 80% on `processing/common/` (M6) |
| `java` | every push: `./mvnw -B -ntp test`. Pull requests and manual runs: `verify` | With `verify` also `scripts/check_openapi_contracts.py` and `docker compose --profile apps build`; test reports are kept as an artifact on failure |
| `e2e` (`e2e.yml`, M6) | nightly (02:00 UTC) and manual runs | `scripts/run_e2e.py`: in its own Compose project, from empty volumes, `seed --size small`, Bronze, Silver and Gold (each Spark job in local mode); then `data-api-service` with an empty cache, Superset from an empty metadata database and HiveServer2 over the same catalog; then `tests/integration/gold` (reconciliation), `test_defect_manifest.py` (DQ against the manifest), `tests/e2e` (the Data API's `/360` p95 cold and warm, PII and audit checks, §7.6; then Silver and Gold rebuilt with `--full`, every table's row count and checksum unchanged, §10.1; then Superset: the example dashboard's five charts for `admin` and `analyst`, its totals against Gold, the `analyst` refused edits and SQL Lab, the `superset` Trino user refused Silver; then Hive: every Gold table read in full through HiveServer2 equal to Trino, and one aggregate per table, M7) and `tests/integration/data_api` (the contract); `down -v` always |
| `integration` | pull requests and manual runs | The README quick start on a clean runner (identities, `lake` + `apps` up, buckets, `platform_meta` migration, `seed --size small`, 30 s of `simulate`, `extract --all`), then **every** test (`-m "integration or not integration"`) and a coverage gate ≥ 80% on `ingestion/` alone (`coverage report --include`, M6); container logs on failure; `down -v` always |

- **Where the coverage gates run.** Each target package has its own gate, so one cannot hide a gap in the other (M6). `processing/common/` is gated in the `python` job: its DQ engine is Spark code, tested on a local SparkSession with the optional `spark` dependency group (unit tests alone: 100%, M6). The ≥ 80% target for `ingestion/` is enforced in the `integration` job, where unit and integration tests run together. The source readers, the object store and the metadata store are I/O code that only real databases exercise: unit tests alone reach about 70% and the combined run about 85% (M1). The NiFi proof of concept (`ingestion/nifi/`, ADR-026) is left out of the count: most of it needs a running NiFi.
- **Settings** live in `pyproject.toml`: ruff with line length 120 and rules `E, F, W, I, B, BLE, UP, SIM, RUF`. mypy is lenient: `check_untyped_defs` is on, while `strict_optional` is off, because `fetchone()[0]` on a query that always returns a row is common here.
- **The repository checks are small Python scripts** (`scripts/check_*.py`, unit-tested), not shell snippets in the workflow, so they behave the same on Windows and in CI.

---

## 15. Environment, resources and repository

### 15.1 Local environment
- Windows 11 + Docker Desktop on WSL2. **Set a WSL memory limit** in `%UserProfile%\.wslconfig` (e.g. `memory=11GB`, `processors=6`) so the host stays usable on 16 GB.
- Add `.gitattributes` forcing **LF** line endings for `*.sh`, `*.py`, `Dockerfile` and `mvnw`, and **CRLF** for `mvnw.cmd`. CRLF breaks scripts mounted into Linux containers and the Maven Wrapper in CI.
- Python 3.11 or 3.12 (whichever the chosen Spark version supports), managed with `uv`.
- **JDK 21** (Eclipse Temurin) on the host for IDE work and local builds. **Maven** runs through the Maven Wrapper (`./mvnw` in Git Bash, `mvnw.cmd` in PowerShell), so no global Maven install is needed and everyone uses the same Maven version. Service images are built with layered JARs on a Java 21 JRE base image (§15.4.4).
- Versions of Spark, Kafka (KRaft mode, no ZooKeeper), Debezium, Airflow, Iceberg and Trino are **pinned at the start of each milestone**, after checking compatibility (for example, that the Iceberg Spark runtime supports the chosen Spark version). They are recorded in `infrastructure/VERSIONS.md`.

### 15.2 Docker Compose profiles and memory budget

Not everything runs at once. Services are grouped into compose profiles.

| Profile | Services | Approx. RAM (to be measured in M1) |
|---|---|---|
| `sources` | 3 × Postgres, MongoDB | ~1.0 GB (databases measured idle in M1: ≈ 310 MiB). The generator runs on the host (`uv run python -m generator`), not in compose. |
| `apps` | `customer-service`, `policy-service`, `payment-service`, `claims-service` (≤ 350 MB each) | ~1.4 GB (measured in M1 after a smoke test: ≈ 1.05 GiB, 210–292 MiB each) |
| `lake` | Object storage, `platform_meta` Postgres | ~0.5 GB (measured in M1 after the first full extraction, ≈ 13 MB of Bronze: SeaweedFS ≈ 292 MiB, `platform_meta` ≈ 41 MiB) |
| `spark` | Spark master + 1 worker (2 cores, 2–3 GB) | ~3.0 GB (measured in M3: master ≈ 250 MiB and worker ≈ 265 MiB idle; at the 10M-payment benchmark the worker peaked at 2.3 GiB of its 2.5 GiB limit and the driver container at 0.7 GiB) |
| `catalog` | Hive Metastore (+ its Postgres DB) | ~0.8 GB (measured in M2 after a Silver build: metastore ≈ 150–215 MiB of a 1 GiB limit, its Postgres ≈ 55–100 MiB of 256 MiB) |
| `query` | Trino (single node), `data-api-service` | ~1.9–2.4 GB (measured in M3: Trino ≈ 960 MiB of its 1.5 GiB limit after queries; `data-api-service` has the 384 MiB limit of §15.4.4) |
| `streaming` | Kafka (KRaft, 1 broker), Kafka Connect + Debezium, the stream jobs | ~2.0 GB (measured in M4: Kafka ≈ 298 MiB, Connect ≈ 268 MiB of 768 MiB limits; one streaming job ≈ 684 MiB of 1 GiB. Measured in M6: 686 MiB idle, 957–990 MiB after a micro-batch with monitoring on or off — the growth is the Spark driver heap to its 768m, not the monitoring push — so the job limit is **1280 MiB**; measured total of sources + lake + catalog + streaming + one stream job = 3.17 GiB, ≈ 3.5 GiB with monitoring) |
| `orchestration` | Airflow (LocalExecutor) + metadata DB | ~2.0 GB |
| `monitoring` | Prometheus, Grafana, Alertmanager, `postgres-exporter-policy`, `postgres-exporter-payment`, `kafka-exporter`, `statsd-exporter`, `pushgateway` | ~0.7 GB (measured in M6 idle: ≈ 370 MiB; limits total 704 MiB: Prometheus 224, Grafana 288, Alertmanager 64, exporters 24–32 each) |
| `bi` | Apache Superset + its metadata database (M6) | ~2 GiB of limits: Superset 1 GiB, metadata DB 256 MiB, one-shot init 768 MiB (measured in M6 after the live checks and a restart: Superset ≈ 207–222 MiB, metadata DB ≈ 59–60 MiB) |
| `hadoop` | NameNode, DataNode, ResourceManager, NodeManager (Apache Hadoop 3.4.2), and `hive-metastore-hdfs` + its Postgres DB for the HDFS lake (M7, ADR-027) | ~4.9 GiB of limits: NameNode and DataNode 512 MiB each, ResourceManager 640 MiB, NodeManager 2.25 GiB (1,792 MB of it for YARN containers), metastore 768 MiB, its DB 256 MiB (measured idle in the spike: NameNode 161, DataNode 141, ResourceManager 239, NodeManager 194 MiB). `scripts/run_hdfs.py` stayed at or below 1.69 GiB at its checkpoints (2026-12-22) |
| `hive` | HiveServer2 3.1.3 (M7, ADR-027); needs `catalog` | 1 GiB limit (about 700 MiB after queries in the spike; the E2E suite grew by 0.2 GiB when it started) |

Typical working sets:
- M1: `sources` + `apps` + `lake` ≈ 2.9 GB
- M4 demo: `sources` + `apps` + `lake` + `spark` + `catalog` + `streaming` ≈ 8.7 GB
- M7 HDFS check (`scripts/run_hdfs.py`): `lake` + `sources` + `catalog` for the object-store build, then `hadoop` instead of `catalog`; at most 1.69 GiB measured.
- Large benchmarks: stop `apps` (the legacy-import seed doesn't need the services), which frees ~1.4 GB for Spark.
- Full stack: ≈ 13.6 GB. This **does not fit** under an 11 GB WSL limit. Run `query`/`orchestration` or `monitoring` as needed, or use a cloud VM for full demos and large benchmarks.
- As measured in M3, the reference laptop's Docker VM has **4 CPUs and 6 GiB** (`docker info`), not the 11 GB above. M3's benchmark ran with only `lake`, `catalog` and `spark` up.

### 15.3 Repository structure

The project.md layout, adjusted. Directories are created only when their milestone starts.

```
enterprise-data-lake/
├── contracts/                 # data contracts (YAML, versioned), incl. contracts/external/
├── generator/                 # data generator / simulator
│   ├── profiles/              # statistical profiles (default.yaml + calibrated, committed)
│   └── calibration/           # public-column → profile-parameter mappings
├── data/external/             # raw public downloads (GIT-IGNORED)
├── services/                  # Spring Boot (Java 21) Maven multi-module build
│   ├── pom.xml                # parent + aggregator (packaging=pom)
│   ├── mvnw, mvnw.cmd, .mvn/  # Maven Wrapper
│   ├── common/                # shared: errors, API-key security, chaos profile, logging
│   ├── customer-service/
│   ├── policy-service/        # incl. outbox
│   ├── payment-service/
│   ├── claims-service/        # incl. extraction API
│   └── data-api-service/
├── ingestion/
│   ├── batch/                 # Python extractors
│   ├── debezium/              # connector configs
│   └── nifi/                  # Phase 2 POC flows
├── processing/
│   ├── common/                # spark session, io, dq engine, utils
│   ├── silver/
│   ├── gold/
│   └── streaming/
├── data-quality/rules/
├── orchestration/dags/
├── serving/                   # trino catalogs, hive DDL, superset assets
├── infrastructure/
│   ├── compose/               # compose files per profile, incl. storage-seaweedfs.yml (active backend)
│   ├── storage/
│   │   ├── access-matrix.yaml      # single source of truth for bucket permissions (§6.1)
│   │   └── seaweedfs/              # the ONLY backend-specific config, generated from the matrix
│   ├── postgres/init/         # source-DB role script, run once per volume (§15.4.5)
│   ├── mongo/init/            # claims-DB users script, run once per volume (§15.4.5)
│   ├── docker/                # custom images (spark w/ iceberg + hadoop-aws jars, java-service template)
│   ├── monitoring/            # prometheus, alert rules, grafana provisioning
│   └── VERSIONS.md
├── tests/{unit,contract,integration,e2e,chaos}/
├── benchmarks/
├── docs/{architecture,data-dictionary,runbooks,decisions,performance}/
├── scripts/
├── .env.example
├── docker-compose.yml         # includes the profile files
├── pyproject.toml
└── README.md
```

Changes from project.md:
- `storage/bronze|silver|gold` is dropped, because data lives in object storage, not the repo.
- `contracts/`, `generator/`, `data/external/` and `benchmarks/` are added.
- `docs/data-sources.md` records every public dataset's origin, licence and use.
- `services/` is added. It is the only Java code; everything under `ingestion/`, `processing/`, `generator/` and `orchestration/` stays Python.

### 15.4 Configuration plans

These are the plans that Milestone 1 (storage, Maven) and Milestones 2 to 4 (Spark, Iceberg, Trino) implement. Exact versions are pinned in `infrastructure/VERSIONS.md` at the start of each milestone.

#### 15.4.1 Object storage: SeaweedFS active, S3 API only (ADR-002)

> **v0.6 amendment (2026-12-11).** The MinIO community image became unavailable (repository archived, no anonymous pull, the 2025-10 security release never published as an image). The first fallback trigger in ADR-002 is therefore met: **SeaweedFS is the active backend**, MinIO is recorded as unavailable, and **no standby backend is maintained**. Details and evidence: [ADR-002 amendment](../decisions/ADR-002-object-storage.md). Everything below applies to the **active backend**; the conformance suite stays endpoint-agnostic (`S3_ENDPOINT` / `STORAGE_BACKEND`).

**One configuration for every component.** These values live in `.env`, with `.env.example` committed. Switching backends changes **no** application configuration.

| Variable | Value (backend-independent) | Notes |
|---|---|---|
| `STORAGE_BACKEND` | `seaweedfs` | Chooses which compose file the `lake` profile includes |
| `S3_ENDPOINT` | `http://object-store:9000` | The container gets the network alias `object-store` and listens on 9000 (SeaweedFS is started with `-s3.port=9000`) |
| `S3_REGION` | `us-east-1` | Placeholder; the SDKs require one |
| `S3_PATH_STYLE_ACCESS` | `true` | No virtual-host DNS locally |
| `BUCKET_LANDING`, `BUCKET_BRONZE`, `BUCKET_SILVER`, `BUCKET_GOLD`, `BUCKET_PLATFORM` | `landing`, `bronze`, `silver`, `gold`, `platform` | One bucket per layer (ADR-024, §6.1). Code reads the names from these variables. |
| `S3_ACCESS_KEY_<COMPONENT>` / `S3_SECRET_KEY_<COMPONENT>` | One key pair per component (§13); `<COMPONENT>` is the `env_id` in `infrastructure/storage/access-matrix.yaml` (`FILE_DROP`, `INGESTION`, `SPARK_BATCH`, `SPARK_STREAMING`, `MAINTENANCE`, `TRINO`) | Never committed |
| `S3_ADMIN_ACCESS_KEY` / `S3_ADMIN_SECRET_KEY` | Bootstrap admin identity | Used only by `scripts/init_*` (buckets, users). SeaweedFS reads it from its `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` environment variables, so anonymous access is rejected from the very first start. No application component uses it. |
| `S3_ENDPOINT_HOST` | `http://127.0.0.1:9000` | The same store as seen from the host, for scripts run outside Docker. Containers always use `S3_ENDPOINT`. Use `127.0.0.1`, not `localhost`: on Windows, `localhost` tries IPv6 first and adds about 2 s to every new connection (measured: the conformance suite took 280 s instead of a few seconds). |
| `S3_HOST_PORT` | `9000` | Host port the S3 API is published on, bound to `127.0.0.1` only |

**SeaweedFS hardening (verified in step 2):**
- Usage telemetry to `telemetry.seaweedfs.com` is **on by default**; it is switched off with `-master.telemetry=false`.
- The filer's internal IAM gRPC port is **unauthenticated**, so only the S3 port is published, on `127.0.0.1`. All other SeaweedFS ports stay inside the Docker network.
- `-s3.autoCreateBucket=false`: buckets exist only if `init_object_store.py` created them.
- `-volume.max=0` with `-master.volumeSizeLimitMB=1024` and `-volume.minFreeSpace=5`. The default of 10 volumes would cap storage at about 10 GiB.

**Compose file:**
- `infrastructure/compose/storage-seaweedfs.yml`: `weed server -s3`, a single node, pinned by **tag and image digest**.

**Bootstrap:**
- `scripts/init_object_store.py` creates the five buckets **through the S3 API (boto3)**, so it stays portable across backends. Running it again is harmless.
- Users, keys and access policies are backend-specific. They live only in `infrastructure/storage/<backend>/`: the SeaweedFS `s3.json` identities file with bucket-scoped actions. **It is generated from one source of truth**, `infrastructure/storage/access-matrix.yaml`, which is the §6.1 matrix.

**The "S3 API only" rule:**

| Component | How it addresses storage |
|---|---|
| Spark, Hadoop, Iceberg, Hive Metastore, Trino | `s3a://` URIs (table locations, checkpoints, Bronze paths) |
| Python (pyarrow, boto3) and any Java S3 access | An S3 SDK configured from the same variables. Python libraries address objects as bucket and key (pyarrow uses `s3://bucket/key`), because `s3a://` is a Hadoop-only scheme. It is the same S3 API and the same objects. |
| **Forbidden in application code** | The MinIO SDK, `mc`, the SeaweedFS filer API, and backend-only features (bucket notifications, admin APIs). A CI check fails if `minio` or `seaweed` is imported outside `infrastructure/` and `scripts/init_*`. |

**Conformance suite** (`tests/integration/object_store/`) proves that the active backend does everything the platform needs:
1. Create a bucket. Put, get and overwrite objects. Ranged `GET`.
2. Multipart upload (≥ 2 parts × 8 MB).
3. List with a prefix and pagination (> 1,000 keys). Copy and delete; these are used by the staging → commit step in §5.1.
4. Spark writes and reads Parquet over `s3a://`.
5. Iceberg create, append, `MERGE`, snapshot expiry and compaction.
6. Spark Structured Streaming checkpoint write and recovery.
7. Trino reads an Iceberg table written by Spark (from M3).
8. Per-component access: for every cell of the §6.1 access matrix, allowed operations succeed and denied ones fail with `403`. For example, the extractor key cannot write to `silver`, and the Trino key cannot write anywhere.

It runs against **SeaweedFS on every pull request**. If a fallback to another backend ever happens, the same suite must pass on the replacement, once, before the switch is signed off.

**When to fall back again.** Any one of these triggers a move to another backend (Garage is the recorded candidate):
1. The pinned SeaweedFS image can no longer be pulled, or no maintained build exists for a needed fix.
2. A high or critical CVE in the SeaweedFS image has no patched image within 30 days.
3. The conformance suite fails on SeaweedFS for a capability the platform needs.

The procedure is in runbook `rb-storage-backend-switch.md`:
1. Set `STORAGE_BACKEND` (and the `lake` profile's compose file) to the new backend.
2. Run `init_object_store.py` and the new backend's user and policy generator.
3. Run the conformance suite.
4. Restore data, either by replaying from the sources and Kafka or by an S3-to-S3 copy (e.g. `rclone sync`).
5. Run the E2E suite.

#### 15.4.2 Spark, Iceberg and Trino storage configuration

```properties
# spark-defaults.conf (values injected from env)
spark.hadoop.fs.s3a.endpoint                    ${S3_ENDPOINT}
spark.hadoop.fs.s3a.path.style.access           true
spark.hadoop.fs.s3a.connection.ssl.enabled      false
spark.hadoop.fs.s3a.aws.credentials.provider    org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
# fs.s3a.access.key / secret.key: per job, from that job's component credentials

spark.sql.extensions                            org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.lake                          org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lake.type                     hive
spark.sql.catalog.lake.uri                      thrift://hive-metastore:9083
spark.sql.catalog.lake.warehouse                s3a://platform/warehouse/
spark.sql.catalog.lake.io-impl                  org.apache.iceberg.hadoop.HadoopFileIO
spark.sql.defaultCatalog                        lake
```

**Namespaces**, each created with an explicit `LOCATION` in its own bucket (ADR-024). The catalog's `warehouse` is only a fallback.

| Namespace | Location | Holds |
|---|---|---|
| `bronze` | `s3a://bronze/` | **Only** the Iceberg CDC tables, created with explicit table locations under their source-system prefix (`s3a://bronze/payment/payments_cdc/`, `s3a://bronze/policy/policy_events/`). Batch Bronze stays plain Parquet, read by path. |
| `silver` | `s3a://silver/` | Silver tables and quarantine tables |
| `gold` | `s3a://gold/` | Gold tables |

**Credentials per bucket.** A Spark job that touches several buckets uses one component key pair (§6.1 matrix). The S3A per-bucket options (`fs.s3a.bucket.<name>.*`) are available if a bucket ever needs different settings, but they are not used by default.

**FileIO choice.** `HadoopFileIO` over S3A means Spark, Iceberg and plain-Parquet access share **one** storage configuration. Iceberg's native `S3FileIO` is evaluated in the M3 performance work; switching to it would be recorded in a new ADR.

**Spark image** (`infrastructure/docker/spark/`):
- `hadoop-aws` matching Spark's bundled Hadoop version, plus its AWS SDK bundle.
- `iceberg-spark-runtime-<spark>_<scala>`.
- `spark-hadoop-cloud`, which holds the S3A committer classes that the commit protocol below names. Without it every SQL write fails.
- Python 3.12, the project's version, for the driver and the Python workers. The base image ships 3.10, and the jobs import the project's own modules.
- All versions pinned and compatibility-checked together (`infrastructure/VERSIONS.md`).

As built (M3), the jobs run on a **standalone cluster**: a master, one worker (2 cores, 2 GiB for executors) and the driver in the job's client container, in client mode (`SPARK_MASTER=spark://spark-master:7077`; `local[2]` still runs a job alone). The driver advertises its address on the compose network so the executors can reach it. Plain Parquet writes use the S3A **magic committer** (`spark.sql.sources.commitProtocolClass` = `PathOutputCommitProtocol`, `fs.s3a.committer.name=magic`): tasks upload straight to the bucket as uncompleted multipart uploads, record them in the bucket, and the job commit completes them. M2's directory committer kept that record on the local disk of the container that ran the task, which only worked while driver and executors shared one container; on the cluster it committed no files. The magic committer needs a consistent store, which the S3-compatible backend is (§15.4.1).

**Hive Metastore** (`infrastructure/docker/hive-metastore/`, `catalog` profile):
- **Version 3.1.3, not 4.x.** Spark's and Iceberg's Hive client calls the Thrift method `get_table`, which Hive 4 removed (HIVE-26537). Against a 4.x metastore every table operation fails with `Invalid method name: 'get_table'`.
- Postgres stores the catalog: its own `metastore_db`, separate from `platform_meta`. The schema tool creates the schema on first start.
- The metastore has an **S3A key pair of its own**, the maintenance component's (§6.1). `CREATE NAMESPACE … LOCATION` makes the metastore create the directory itself.
- The site file holds that key pair and the database password, so `scripts/init_metastore_config.py` generates it from `.env` into the git-ignored `infrastructure/hive/generated/`.
- It runs Hive's lock clean-up (`AcidHouseKeeperService`), which is off by default in a standalone metastore. Iceberg takes a metastore lock for each commit; without the clean-up, a job that dies while committing blocks its table for ever.
- Namespace locations are bucket roots **with** the trailing slash (`s3a://silver/`). The metastore turns a bare `s3a://silver` into an empty Hadoop path and refuses it.

**Trino** (`infrastructure/trino/catalog/lake.properties`, `query` profile):
- Iceberg connector against the same Hive Metastore.
- Native S3 file system with the same endpoint, path-style access and region.
- Read-only credentials.
- That Trino reads `s3a://` table locations is verified by item 7 of the conformance suite.

#### 15.4.3 Maven build (ADR-023)

**Parent `services/pom.xml`** (packaging `pom`; parent and aggregator):

| Section | Content |
|---|---|
| `<parent>` | `org.springframework.boot:spring-boot-starter-parent`, pinned to a **supported** Spring Boot 4.x line (version in `infrastructure/VERSIONS.md`). It supplies dependency and plugin management. |
| `<properties>` | `java.version=21`, `maven.compiler.release=21`, `project.build.sourceEncoding=UTF-8`; versions for springdoc and Testcontainers |
| `<modules>` | `common`, `customer-service`, `policy-service`, `payment-service`, `claims-service`, `data-api-service` |
| `<dependencyManagement>` | Testcontainers BOM, springdoc, the internal `common` artifact |
| Build plugins (all modules) | **maven-enforcer-plugin**: requires Java 21 and Maven ≥ 3.9, plus dependency convergence. **maven-surefire-plugin**: unit tests (`*Test`). **maven-failsafe-plugin**: integration tests (`*IT`, Testcontainers) in `verify`. **jacoco-maven-plugin**: report, plus a `check` of ≥ 70% line coverage on domain and service packages (§14). |
| Plugin management | **spring-boot-maven-plugin** (repackage, layered JAR), activated only in service modules, not in `common` |

**Module `pom.xml`** files inherit from the parent. Typical dependencies:

Artifact names follow Spring Boot 4, where each technology has its own starter and test starter (Flyway needs `spring-boot-starter-flyway`), and Testcontainers 2, where modules are named `testcontainers-<module>`. Spring Boot 4 uses **Jackson 3** (`tools.jackson.*`).

| Module | Dependencies |
|---|---|
| All services | `common`; `spring-boot-starter-webmvc`, `-validation`, `-actuator`, `-security`; `micrometer-registry-prometheus`; `springdoc-openapi-starter-webmvc-ui`; test: `spring-boot-starter-test`, `spring-boot-starter-webmvc-test`, `spring-boot-starter-security-test`, `spring-boot-testcontainers`, `testcontainers-junit-jupiter` |
| `customer-`, `policy-`, `payment-service` | `spring-boot-starter-data-jpa`, `postgresql`, `spring-boot-starter-flyway` + `flyway-database-postgresql`; test: `spring-boot-starter-data-jpa-test`, `testcontainers-postgresql` |
| `claims-service` | `spring-boot-starter-data-mongodb`; test: `testcontainers-mongodb` |
| `data-api-service` | `trino-jdbc`, `spring-boot-starter-jdbc` (for `platform_meta`), `spring-boot-starter-cache` + Caffeine |

**Commands**

| Purpose | Command (run from `services/`) |
|---|---|
| Build and unit tests (every push) | `./mvnw -B -ntp test` |
| Full check (pull requests) | `./mvnw -B -ntp verify` |
| One service and its dependencies | `./mvnw -pl policy-service -am verify` |
| Run one service locally | `./mvnw -pl claims-service spring-boot:run -Dspring-boot.run.profiles=local` |

**OpenAPI export.** An integration test in each service fetches `/v3/api-docs.yaml` and writes `target/openapi/<service>-v1.yaml`. The committed copy is `contracts/<source>/<service>-v1.yaml`, next to the data contracts of the same source (`crm/customer-service-v1.yaml`, `policy/…`, `payment/…`, `claims/claims-service-v1.yaml`). `scripts/check_openapi_contracts.py` diffs the two in CI (§14); `--update` accepts an intended change, which is then committed in the same pull request. Data contracts are named after their entity (a lower-case identifier), so the hyphenated spec files are never read as data contracts. `customer-service` has two documents, one springdoc group per API version: `/v3/api-docs.yaml/v1` and `/v3/api-docs.yaml/v2`, exported to `customer-service-v1.yaml` and `customer-service-v2.yaml`. Its ungrouped document is off (`springdoc.enable-default-api-docs=false`).

#### 15.4.4 Java runtime and container images

- **One multi-stage Dockerfile template**, `infrastructure/docker/java-service/Dockerfile`. Build context is `services/`; the `SERVICE` build arg selects the module.
  - Build stage: `eclipse-temurin:21-jdk-noble` (digest-pinned) runs `./mvnw -pl <service> -am package -DskipTests`, with the Maven repository as a BuildKit cache. It installs `unzip`: without it the wrapper downloads the `.tar.gz` distribution, which fails the SHA-256 pinned for the `.zip`.
  - Runtime stage: `eclipse-temurin:21-jre-noble` (digest-pinned) with Spring Boot layered-JAR extraction (better Docker layer caching), running as non-root uid 10001.
- **Memory:** container `mem_limit: 384m` with `JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=65 -XX:+UseSerialGC -XX:+ExitOnOutOfMemoryError"`. This targets ≤ 350 MB RSS, matching the `apps` budget in §15.2. SerialGC is the lowest-overhead collector for small heaps. Measured in M1: 210–292 MiB per service.
- **Health:** compose `healthcheck` on `/actuator/health/readiness`.
- **`VERSIONS.md` records** Temurin 21 (exact update), the Maven Wrapper's Maven version, Spring Boot, springdoc, Testcontainers, and the object-storage image (SeaweedFS tag and digest).

#### 15.4.5 Source databases (`sources` profile)

Defined in `infrastructure/compose/sources.yml`. Images are pinned by tag and digest in `infrastructure/VERSIONS.md`.

| Service (in-network host) | Engine | Database | Host port (127.0.0.1 only) | Server settings |
|---|---|---|---|---|
| `crm-db` | PostgreSQL 17 | `crm_db` | `CRM_DB_HOST_PORT` (5433) | defaults |
| `policy-db` | PostgreSQL 17 | `policy_db` | `POLICY_DB_HOST_PORT` (5434) | `wal_level=logical`, 4 slots / WAL senders (outbox CDC, §5.2) |
| `payment-db` | PostgreSQL 17 | `payment_db` | `PAYMENT_DB_HOST_PORT` (5435) | `wal_level=logical`, 4 slots / WAL senders (table CDC, §4.4) |
| `claims-db` | MongoDB 8.0 | `claims_db` | `CLAIMS_DB_HOST_PORT` (27017) | `--wiredTigerCacheSizeGB 0.25` (the default ignores `mem_limit`) |

- **Users** are created by init scripts that run **once**, when a container initialises an empty volume: `infrastructure/postgres/init/01-roles.sh` (shared by the three PostgreSQL services) and `infrastructure/mongo/init/01-users.js`. Roles and privileges are listed in §13. Default privileges (`ALTER DEFAULT PRIVILEGES FOR ROLE <db>_owner`) give `<db>_app` and `<db>_extract` access to every table Flyway creates later, without per-migration grants.
- **Passwords** come from `.env` (`POSTGRES_SUPERUSER_PASSWORD`, `<DB>_DB_{OWNER,APP,EXTRACT}_PASSWORD`, `MONGO_ROOT_*`, `CLAIMS_DB_{APP,EXTRACT}_PASSWORD`). Compose refuses to start if one is missing. Changing a password later does not change it in an existing database: alter the role by hand, or remove that service's volume.
- **No tables are created here.** Schemas belong to the services (Flyway for PostgreSQL; index creation on startup for MongoDB, §4.7).
- **Debezium's user and publications** (§13) are not created yet. They are set up in M4. Creating a `REPLICATION` role needs the superuser, so this cannot be a Flyway migration run as `<db>_owner`.
- **Tests:** `tests/integration/sources/` checks every role against §13, as well as `wal_level` and the UTC server time zone.

#### 15.4.6 Source services (`apps` profile)

Defined in `infrastructure/compose/apps.yml`; one image per service from the §15.4.4 template. Start with `docker compose --profile apps up -d --build --wait`. The databases are in the `apps` profile too, so they start with it.

| Service | Port (127.0.0.1 only) | Database (in-network) | Runtime user / migration user |
|---|---|---|---|
| `customer-service` | `CUSTOMER_SERVICE_HOST_PORT` (8081) | `crm-db:5432` | `crm_app` / `crm_owner` (Flyway) |
| `policy-service` | `POLICY_SERVICE_HOST_PORT` (8082) | `policy-db:5432` | `policy_app` / `policy_owner` (Flyway) |
| `payment-service` | `PAYMENT_SERVICE_HOST_PORT` (8083) | `payment-db:5432` | `payment_app` / `payment_owner` (Flyway) |
| `claims-service` | `CLAIMS_SERVICE_HOST_PORT` (8084) | `claims-db:27017` | `claims_app` (indexes created on startup) |

- **Secrets** from `.env`: the `<DB>_DB_APP_PASSWORD` and `<DB>_DB_OWNER_PASSWORD` of each database, plus `SIMULATOR_API_KEY`, `EXTRACTOR_API_KEY` and `ADMIN_API_KEY` (§13). Compose refuses to start if one is missing.
- **Health:** `/actuator/health/readiness`, which is UP only after migrations ran and the database is reachable.
- **Open endpoints** (no key): health, info, Prometheus metrics, `/v3/api-docs` and Swagger UI. Every `/v1` endpoint (and `/v2` in `customer-service`) needs the `simulator` key in M1.
- **On the host** (outside Docker), a service runs with the `local` Spring profile, which reads `.env` and the published database ports.

---

## 16. Architecture decision records

Each record becomes its own file under `docs/decisions/` once accepted. Index: [docs/decisions/README.md](../decisions/README.md). **Accepted so far: ADR-002, ADR-003, ADR-010, ADR-012, ADR-014, ADR-023, ADR-024, ADR-025, ADR-026, ADR-027.**

| ADR | Decision | Status | Alternatives considered |
|---|---|---|---|
| 001 | Monorepo for all components. Exception: the dashboard frontend has its own repository (owner's decision, 2026-12-16; §12.5) | Proposed | Polyrepo (unnecessary overhead for one engineer) |
| [002](../decisions/ADR-002-object-storage.md) | **SeaweedFS** as the active S3-compatible object storage (amended 2026-12-11: MinIO's community image became unavailable, which met the recorded fallback trigger). All application code uses the S3 API only (`s3a://` in Spark, Hadoop and Iceberg; the S3 SDK in Python). No standby backend while SeaweedFS works; Garage is the recorded candidate if it ever fails. HDFS remains a separate M7 milestone. Configuration plan: §15.4.1. | **Accepted** (2026-12-11; amended 2026-12-11) | MinIO (image unavailable), Garage, Ceph RGW; HDFS from day one (heavy); local filesystem (not representative) |
| [003](../decisions/ADR-003-table-formats.md) | Batch Bronze: plain Parquet partitioned by `ingest_date` + `batch_id`. **CDC Bronze: Apache Iceberg, append-only**, written by Spark Structured Streaming, which also upserts into Silver. Silver and Gold: Apache Iceberg. | **Accepted** (2026-12-11; amended in v0.4 for CDC Bronze) | Plain Parquet for CDC Bronze (small files, manual exactly-once bookkeeping); Iceberg for all Bronze (more complex M1); Delta Lake (weaker Trino/Hive story for this stack) |
| 004 | Medallion architecture (Bronze, Silver, Gold) | Proposed | — |
| 005 | One ingestion path per source table at a time; payments move from batch to CDC at M4 | Proposed | Dual-path writes with conflict resolution (complex, error-prone) |
| 006 | Deterministic `batch_id` and `_record_id` for idempotency | Proposed | Random UUIDs (reruns duplicate data) |
| 007 | Order record versions by source version (LSN / `updated_at`), never by arrival time | Proposed | Last-write-wins by ingestion time (wrong under reordering) |
| 008 | Debezium JSON converter without Schema Registry in M4; revisit Avro + Schema Registry in M6 | Proposed | Avro from the start (more RAM and moving parts while learning) |
| 009 | Custom YAML-driven DQ rules in PySpark | Proposed | Great Expectations or Soda (heavier; can wrap later) |
| [010](../decisions/ADR-010-trino-and-hive-metastore.md) | **Trino** as the first SQL engine (M3); HiveServer2 in M7. **Hive Metastore 3.1.3** as the shared Iceberg catalog for Spark and Trino (not 4.x, §15.4.2) | **Accepted** (2026-12-14) | Iceberg REST catalog / Nessie; Hive-only from the start |
| 011 | Soft deletes (`deleted_at`) in batch-ingested sources | Proposed | Periodic full-key reconciliation to detect hard deletes |
| [012](../decisions/ADR-012-streaming-as-supervised-service.md) | Streaming job runs as a long-lived service, supervised by Airflow health checks, **not** as an Airflow task | **Accepted** (2026-12-17) | Airflow-launched streaming task (fights Airflow's batch model) |
| 013 | UTC everywhere; money as `DECIMAL(12,2)`; single currency (USD) | Proposed | — |
| [014](../decisions/ADR-014-airflow-localexecutor.md) | Airflow with LocalExecutor in dev | **Accepted** (2026-12-17) | CeleryExecutor (needs Redis and workers, more RAM) |
| 015 | Python extractors land Bronze with `pyarrow` (no Spark needed in M1–M2) | Proposed | Spark JDBC extraction (heavier; less control over watermarks) |
| 016 | **Hybrid data strategy.** A synthetic generator produces all source-system data. Public datasets (Kaggle or open data) are used only to calibrate generator profiles and, optionally, to seed a starting history. Profiles are committed; raw public data is not. | Proposed | Public dataset only (static, single table, unknown defects, too small); purely synthetic with guessed distributions (less realistic) |
| 017 | External file ingestion through a landing zone, with content-hash deduplication and whole-file reject | Proposed | Loading reference data straight into Silver (skips Bronze and replay); row-level partial loads of bad files |
| 018 | **Spring Boot for the application layer (required).** The four source systems are Spring Boot services that own their databases; serving to applications goes through a Spring Boot Data API. **All data-platform code (ingestion, processing, DQ, orchestration) stays Python and SQL.** | Proposed | Generator writing straight into databases (less realistic CDC, no API ingestion); Spring Boot for pipelines (fights the PySpark and Airflow ecosystem) |
| 019 | Two write paths into the sources: validated API traffic, and an unvalidated "legacy import" path for bulk seed and defect injection | Proposed | API-only (no realistic bad data; REST too slow for bulk seeding); database-only (services become pointless) |
| 020 | Transactional outbox + Debezium Outbox Event Router for policy domain events; raw table CDC stays for payments, so the two styles can be compared | Proposed | Dual write to the database and Kafka from the service (loses events on a crash); table CDC everywhere (consumers coupled to the database schema) |
| 021 | Claims are ingested through a paginated (keyset cursor), rate-limited REST API from M2, replacing direct MongoDB reads. Answers Q2. | Proposed | Direct MongoDB extraction (no API-ingestion experience); FastAPI (Spring Boot chosen for consistency with ADR-018) |
| 022 | `data-api-service` serves Gold through Trino JDBC, read-only, with role-based PII masking and caching; it doubles as the management-dashboard backend. Answers Q9 (backend). | Proposed | Separate FastAPI dashboard backend (duplicate effort); Superset only (no application-facing access) |
| [023](../decisions/ADR-023-java-21-maven.md) | **Java 21 LTS** (Temurin) and **Maven** (multi-module `pom.xml`, Maven Wrapper) for all Java components. Configuration plan: §15.4.3 and §15.4.4. | **Accepted** (2026-12-11) | Java 25 LTS (newer, smaller ecosystem track record); Gradle (more flexible, but more build logic to learn and maintain) |
| [024](../decisions/ADR-024-bucket-per-layer.md) | **One bucket per layer** (`landing`, `bronze`, `silver`, `gold`, `platform`) with bucket-scoped permissions from a single access matrix. Answers Q14. | **Accepted** (2026-12-11) | Single `lake` bucket with prefix-scoped policies (not portable to SeaweedFS); one bucket per source system (too many buckets, and layer access is the boundary that matters) |
| [025](../decisions/ADR-025-cdc-comparison.md) | Keep **table CDC** for `payment_db.public.payments` and the **transactional outbox** for policy domain events, with the M4 comparison of both styles. Builds on ADR-020. | **Accepted** (2026-12-16) | Table CDC for both (consumers coupled to the database schema); outbox for both (application change for row state); dual write to the database and Kafka (loses or invents events) |
| [026](../decisions/ADR-026-nifi-comparison.md) | Keep **Python** for batch ingestion; the NiFi flow stays a proof of concept (§5.4) | **Accepted** (2026-12-17) | Move batch ingestion to NiFi (windows, batch ids and metadata rebuilt; about 1 GiB of constant memory) |
| [027](../decisions/ADR-027-hadoop-and-hive-on-the-laptop.md) | M7 on the laptop: **Hadoop 3.4.2** HDFS and YARN (`hadoop` profile; Silver and Gold move with `LAKE_ROOT_*`, Spark with `SPARK_MASTER=yarn`, own metastore for the HDFS lake); **HiveServer2 3.1.3** with the **Iceberg 1.6.1** Hive runtime (`hive` profile, local MapReduce), checked against Trino in the E2E suite. Azure and the 50M benchmark postponed by the owner (2026-12-22). From a spike on 2026-12-22. | **Accepted** (2026-12-23) | Iceberg Hive runtime 1.7.2 (Java 11; Hive 3 needs Java 8); HiveServer2 4.x (metastore 3.1.3 compatibility unknown); Hadoop 3.3.6 or 3.5.0; Hive on YARN |

---

## 17. Open questions for review

**No open question blocks Milestone 1.** Decided so far: Q4 (v0.2); Q2 and Q9 (v0.3); Q1, Q3 and Q13 (v0.4); Q14 (v0.5); Q11 (v0.11); Q7 (v0.17); Q5, Q6 and Q8 (v0.21). The remaining questions can be answered during the milestones that need them.

| # | Question | Recommendation |
|---|---|---|
| Q1 | ~~Object storage?~~ **Decided (v0.4):** S3 API only (ADR-002, §15.4.1). **Amended (v0.6):** SeaweedFS is the active backend, because MinIO's community image became unavailable. | — |
| Q2 | ~~Claims access path?~~ **Decided (v0.3):** a Claims API in `claims-service` (Spring Boot) with keyset paging and rate limits, used from M2 (§4.5, ADR-021). Direct MongoDB access only in M1 and the NiFi POC. | — |
| Q3 | ~~Bronze CDC format?~~ **Decided (v0.4):** append-only Apache Iceberg tables, written by Spark Structured Streaming, which also upserts into Silver (ADR-003, §5.2). | — |
| Q4 | ~~External data source: include one?~~ **Decided (v0.2):** yes. Public reference files through a landing zone, starting in M2 with `external.country_region` and an optional `external.market_benchmark` (§5.5). Public datasets also calibrate the generator (§4.6.3). | — |
| Q11 | ~~Which public datasets for calibration?~~ **Decided (v0.11):** the Medical Cost Personal Datasets (DbCL-1.0) for HEALTH premiums by age, and the Analytics Vidhya Nov'22 Insurance Claims Dataset (CC0-1.0) for AUTO claim frequency. Both are recorded with licence, origin and checksum in `docs/data-sources.md`; everything else stays on `default.yaml` assumptions. | — |
| Q12 | Use `seed --from-dataset` at all, or calibration only? | Calibration only for M1; add `--from-dataset` later only if the demo benefits from "real-looking" history |
| Q13 | ~~Java version and build tool?~~ **Decided (v0.4):** Java 21 LTS, Maven with `pom.xml` (ADR-023, §15.4.3). | — |
| Q14 | ~~Bucket layout?~~ **Decided (v0.5):** one bucket per layer (`landing`, `bronze`, `silver`, `gold`, `platform`) with bucket-scoped permissions (ADR-024, §6.1). | — |
| Q5 | ~~Should the Policy DB also use CDC?~~ **Decided (v0.21):** payments only. Policy CDC is not part of M6. | — |
| Q6 | ~~History in Silver (SCD Type 2)?~~ **Decided (v0.21):** not in M6. Bronze keeps the history. | — |
| Q7 | ~~Benchmark scale?~~ **Decided (v0.17):** 1M and 10M payments on the laptop in M3; 50M on a temporary cloud VM in M7. Document both. | — |
| Q8 | ~~Alert channel?~~ **Decided (v0.21):** Alertmanager's UI first. A Discord or Slack webhook can be added later; its URL stays in `.env`. | — |
| Q9 | ~~Management dashboard stack?~~ **Decided (v0.3):** backend = `data-api-service` (Spring Boot, §7.6); frontend = thin React app after M6 if time allows; Grafana until then. | — |
| Q10 | **CI platform:** GitHub Actions? Public repository? | GitHub Actions, public repo (portfolio). Check that no secrets are committed before making it public. |

---

## 18. Milestones and acceptance criteria

A milestone is **done** only when its acceptance criteria are demonstrated, its tests pass in CI, and its documentation is updated (project.md, Rule 3).

### M1 — Foundation
**Tasks**
- Repo skeleton, `pyproject.toml`, `ruff`, `pytest`, CI workflow, `.gitattributes`, `.env.example`, `.wslconfig` guidance.
- Compose profiles `sources`, `apps` and `lake`.
- Object storage per §15.4.1: `storage-seaweedfs.yml` (pinned by digest; SeaweedFS is the active backend per the ADR-002 amendment), the portable `init_object_store.py`, per-backend user and policy config, the conformance suite (items 1–3 and 8 in M1), and runbook `rb-storage-backend-switch.md`.
- Maven build per §15.4.3: parent `pom.xml`, Maven Wrapper, enforcer, surefire/failsafe, JaCoCo; the Dockerfile template per §15.4.4.
- `services/` multi-module build with `common`, and the four business services: thin REST APIs, business rules and state machines, Flyway migrations (which define the schemas in §4.2–4.4), Actuator and Prometheus endpoint, OpenAPI export, Testcontainers tests.
- Source schemas and migrations for the three Postgres DBs; MongoDB collection and indexes.
- Data contracts v1 (YAML).
- Generator: `seed`, `simulate`, defect injection with a ground-truth manifest, `default.yaml` profile, `report` realism check.
- Public data: shortlist and licence-check datasets (Q11); `download_public_data.py`; `calibrate` producing ≥ 1 calibrated profile with provenance; `docs/data-sources.md`.
- `platform_meta` schema: `ingestion_watermarks`, `batch_runs`, `dq_results`.
- Python batch extractors for all four sources → Bronze (Parquet, metadata columns, staging/commit).

**Acceptance criteria**
- [x] `docker compose --profile sources --profile lake up` starts cleanly on the laptop; measured RAM is recorded. *(Measured in `README.md` §Memory: `sources` ≈ 310 MiB, `apps` ≈ 1.05 GiB, `lake` ≈ 330 MiB.)*
- [x] `./mvnw -B -ntp verify` passes from a clean clone, both on Windows (`mvnw.cmd`) and in CI, with Java 21; the enforcer rejects other Java versions.
- [x] The object-store conformance suite passes on **SeaweedFS** (the active backend, in CI), including per-component `403` checks. Switching `STORAGE_BACKEND` requires no change to application configuration.
- [x] All five buckets are created by `init_object_store.py`. Every cell of the §6.1 access matrix is enforced (conformance item 8), and the active backend's users and policies are generated from `access-matrix.yaml`.
- [x] The CI check confirms that no backend-specific SDK is used outside `infrastructure/` and `scripts/init_*`.
- [x] All four services start and report healthy; each owns its own database and runs within its memory cap (measured).
- [x] `simulate` drives realistic traffic **through the APIs**; invalid operations (e.g. completing a payment twice) are rejected with `4xx`.
- [x] Seed `small` completes through the legacy import path; row counts match the generator's report.
- [x] Generated data passes the realism check against its profile (§4.6.7), for both `default` and ≥ 1 calibrated profile.
- [x] A fresh clone with **no Kaggle account** can seed and run using `default.yaml`.
- [x] Every public dataset used has its licence, source and checksum recorded; no raw public data is committed.
- [x] Each extractor lands Bronze with every metadata column in Section 6.3.
- [x] Re-running the same extraction window produces **identical** Bronze content (same `batch_id`, same files, no duplicates).
- [x] Killing an extractor mid-run leaves no committed partial batch and an unchanged watermark.
- [x] Incremental run after `simulate` picks up only changed rows.
- [x] Unit + contract tests pass in CI; README quick-start works from a clean clone.

### M2 — Data Lake Architecture
**Tasks**
- Iceberg + catalog setup; Silver tables; DQ engine and rule catalog; quarantine tables; partitioning per Section 6.4; first Gold dataset (`monthly_revenue`) with local PySpark.
- External file ingestion (§5.5): landing zone, `ingest_external_files` job, `external.country_region` contract and Silver table.
- Claims extraction API in `claims-service` (keyset paging, rate limit, OpenAPI contract); switch the Python claims extractor from MongoDB to the API (resumable cursor, `429` handling).

**Acceptance criteria**
- [x] DQ results match the generator's defect manifest (± 0 for deterministic defects). *`tests/integration/processing/test_defect_manifest.py`, exact: CUS-002 81, CUS-003 52, POL-002 73, CLM-002 7 (seed 20261211, as of 2026-12-11).*
- [x] Every quarantined record has ≥ 1 rule ID and reason. *All 210 quarantined rows (customers 130, policies 73, claims 7), one reason per rule id.*
- [x] Silver `MERGE` is idempotent (checksum test) and order-independent (shuffle-input test). *`tests/integration/processing/test_lake_checks.py` on `payments` and `claims`: a second rebuild, the reverse batch order and a shuffled input give the same checksum.*
- [x] Full rebuild from Bronze equals the incremental result. *Same test, same two tables.*
- [x] Dropping the same external file twice ingests it once; a malformed file lands in `_rejected/` with a reason and nothing reaches Bronze. *`tests/unit/ingestion/test_external.py`.*
- [x] Claims extracted through the API match a direct MongoDB count and checksum for the same window. *Measured once, not automated: 1,924 claims, same files and checksum (§5.1).*
- [ ] With the rate limit forced low, extraction still completes correctly (retries visible in metrics); killing the extractor mid-run and retrying resumes from the stored cursor without duplicates. *Open (§12 retry metrics arrive in M6):* live `429` throttling (`test_throttled_claims_api_completes_under_429`) and mid-run SIGKILL cursor resume (`test_killing_claims_extractor_mid_run_resumes_from_stored_cursor`) are automated and passing in `tests/integration/ingestion/test_extract_live.py`.
- [x] Data dictionary written for Silver tables and `gold.monthly_revenue`. *`docs/data-dictionary/`, with `gold.monthly_revenue_v2`.*

### M3 — Distributed Processing
**Tasks**
- Spark cluster (master + worker) with the Iceberg runtime; all Gold datasets; Trino over the catalog; explain-plan analysis; Pandas-vs-Spark benchmark.

**Acceptance criteria**
- [x] All five Gold datasets build on the Spark cluster and are queryable from Trino. *`processing/gold/build.py --dataset all` on the standalone cluster (2026-12-14): customer_360 9,870 rows, monthly_revenue_v2 185, claims_analytics 304, policy_performance 185, payment_delinquency 937; Trino reads them, and refuses writes (`iceberg.security=read_only`).*
- [x] Gold reconciles with direct source queries (Q1–Q5 answers match to the cent and to the row). The oracle queries run on the source databases and leave out exactly the records DQ excluded (quarantined, or orphaned for a metric that needs the reference), and the report counts them. *`tests/integration/gold/test_reconciliation.py`: every row and column of the five datasets matches a Python `Decimal` recomputation from PostgreSQL and MongoDB; every source row is in Silver or quarantine; the counted exclusions (130 customers, 73 policies, 7 claims quarantined; 515 payments without a policy; 2,836 payments and 48 claims without a customer; 4 claims without a policy) equal the Gold job's.*
- [x] Benchmark report at 1M and 10M payments (hardware, configuration, wall time, peak memory), including where Pandas wins. *`docs/performance/README.md`, scripts in `benchmarks/`: on the same 2-CPU, 4 GiB budget Pandas wins at both scales (1M: 4.6 s vs 38.2 s; 10M: 14.8 s vs 65.4 s), and its memory grows with the data (0.37 → 2.0 GiB) while Spark's is capped.*
- [x] At least one documented optimization with before/after metrics (e.g. broadcast join, AQE, partition pruning). *Broadcasting the policy lookup at 10M payments replaces a sort-merge join that shuffled 522 MiB: revenue step 26.3 → 16.0 s (−39%), peak memory 2.98 → 2.39 GiB. Explain plans of every Gold job in `docs/performance/plans/`.*

### M4 — Streaming and CDC
**Tasks**
- Kafka (KRaft) + Kafka Connect + Debezium; Payment DB logical replication; streaming job → Bronze + Silver; DLQ; disable `ingest_payments_batch`.
- Transactional outbox in `policy-service`; `policy-outbox` connector with the Outbox Event Router; `stream_policy_events` → Bronze + `silver.policy_events`; table-CDC vs outbox comparison ADR.

**Acceptance criteria**
- [x] A payment updated `PENDING → COMPLETED` in Postgres appears in `silver.payments` within **≤ 60 s p95** (measured over ≥ 1,000 events, using `edl_stream_event_latency_seconds`). *1,000 updates through `POST /v1/payments/{id}/complete` (2026-12-16): stream log `latency_to_silver` p95 **54.6 s**, p50 49.5 s, max 55.6 s over 1,000 events (15 s trigger; `latency` at ingestion p95 19.4 s).*
- [x] Inserts, updates and **deletes** are all reflected correctly in Silver. *`streaming_checks.py`: `payments/insert-update-delete` and `payments/a-late-insert-does-not-undo-a-delete` pass; a delete arriving before its insert becomes a tombstone.*
- [x] Bronze CDC tables are provably **append-only**: a test inspects the Iceberg snapshot history and finds only `append` (streaming), `replace` (compaction) and `delete` (whole-partition retention) operations, with no `overwrite`. *`payments/bronze-only-appends`, `events/bronze-only-appends`, `maintenance/bronze-history-has-no-overwrite`; live `payments_cdc` snapshots: 10 `append`, 2 `replace`; `policy_events`: 3 `append`, 1 `replace`.*
- [x] Re-running a micro-batch epoch (forced replay) adds no rows to Bronze, thanks to the `edl.stream-epoch` check. *`payments/replayed-epoch-adds-no-bronze-rows` (Bronze stays at 7 rows) and `events/a-replayed-epoch-is-not-a-duplicate-delivery` pass.*
- [x] After nightly compaction, the previous day's CDC Bronze partition has ≤ 10 data files per stream. *`maintenance/compaction-leaves-at-most-10-files` (14 → 1 files); live maintenance on 2026-12-16: `payments_cdc` and `policy_events` have 1 file per day, both days (2026-12-15, 2026-12-16).*
- [x] Conformance items 5–7 (Iceberg, streaming checkpoints, Trino) pass on the active backend (SeaweedFS). *Item 5: Iceberg create, append, `MERGE`, compaction and snapshot expiry in `streaming_checks.py`. Item 6: the live stream was stopped, 100 payments changed, restarted and processed all 100 with no duplicates. Item 7: Trino read the Spark-written Iceberg tables (`silver.payments` 157,905 rows, `silver.policy_events` 35 rows, 35 distinct).*
- [x] Injected duplicates and out-of-order replays do not change the final Silver state (test). *`payments/duplicates-change-nothing` and `payments/reverse-order-gives-the-same-state` pass; the reverse order keeps a deleted payment deleted.*
- [x] Malformed events land in the DLQ; the stream keeps running. *`payments/poison-goes-to-the-dlq-and-the-rest-arrives`, `payments/dlq-names-each-reason`, `payments/dlq-keeps-the-raw-bytes`, `events/poison-goes-to-the-dlq` pass.*
- [x] Killing and restarting the streaming job loses no events and creates no duplicates. *Live: stopped `stream-payments-cdc`, completed 100 payments, restarted; epoch 9 processed `good=100`, `silver_upserted=100`; Silver holds 157,905 rows and 157,905 distinct `payment_id`.*
- [x] A Debezium snapshot plus streaming gives the same Silver state as the M3 batch path did for the same data. *`equivalence/cdc-equals-batch`: 157,665 batch rows compared with Silver, 157,665 equal, 0 missing, 0 differing, 0 non-CDC versions.*
- [x] Every committed policy status change produces exactly one event in `silver.policy_events` (after deduplication) within ≤ 60 s p95; a rolled-back transaction produces none (test). *Live: 10 created, 10 activated, 5 lapsed → 25 events, `silver_appended=25`, p95 35.5 s (p50 34.9 s); rolled-back outbox insert with event id `…bad` has 0 rows in Silver; `events/duplicates-in-a-batch-are-dropped-and-counted`, `events/a-redelivery-in-a-later-batch-is-dropped-and-counted` pass.*
- [x] Killing `policy-service` immediately after a commit still delivers the event (F12). *Live: policy 80053 committed through `POST /v1/policies`, `policy-service` stopped immediately; `stream_policy_events` epoch 2 delivered the event (`good=1`, `silver_appended=1`) while the service was down.*

### M5 — Orchestration
**Tasks**
- Airflow (LocalExecutor); all DAGs from Section 9.1; retries, timeouts and duration alerts; backfill DAG; streaming health check; NiFi POC begins. *The POC is built and compared (§5.4, ADR-026).*

**Acceptance criteria**
- [x] The complete daily flow runs unattended for 3 consecutive simulated days. *2026-12-12, 13 and 14, run on 2026-12-16 from 15:07 to 15:48 UTC by `scripts/run_simulated_days.py`; see the table below. The script plays the clock and the customers (120 actions a day through the service APIs) and starts only the containers each step needs, because the 6 GiB VM cannot hold them all. Airflow's scheduler created every run: the scheduled DAGs through `airflow backfill create`, `build_silver` from its assets. No task needed a retry and no batch was left over. Three earlier attempts failed and led to fixes: a reconciliation test that ignored the as-of date, overlapping Spark jobs that exhausted the VM's memory, and too many containers in the traffic step.*
- [x] A failed extraction blocks only its dependents; a rerun succeeds without duplicates. *F1 rehearsal on 2026-12-16: with `crm-db` stopped, the CRM extraction failed after 4 attempts and its watermark did not move, while Claims ingestion and the `build_silver` run it triggered succeeded. After the restart the one waiting change arrived in one batch (`e8b05ab317c1503f`, 1 row; 1 row upserted into Silver), and reconciliation passed. Details: [rb-source-down.md](../runbooks/rb-source-down.md).*
- [x] Backfill of an arbitrary 3-day window produces the same Gold as the original runs. *`backfill_entity` for `crm.customers`, 2026-12-13 to 2026-12-16, on 2026-12-16: 3 rows extracted again (`fee948b9ba14a15a`), Silver rebuilt from 12 batches (`b5185266c818065a`: 9,871 rows, 130 quarantined) and every Gold table republished. Row counts and SHA-256 content checksums (`scripts/gold_checksum.py`) are identical before and after for all six tables; see below. One entity and one window were tested.*
- [x] Runbooks F1, F4, F5 and F10 written and rehearsed. *All on 2026-12-16; times, run ids and snapshot ids are in each runbook. F1: source stopped, isolation and catch-up. F4: stream killed, recovered by the scheduled health check, 1 event delivered once. F5: Spark driver killed while writing, recovered by Airflow's retry. F10: publish blocked by the gate, bad build caught by reconciliation, Iceberg rollback, identical rebuild.*

| Simulated day | Batches (rows) | `build_silver` runs | `customer_360` snapshot (rows) | `payment_delinquency` rows that day | Reconciliation |
|---|---|---|---|---|---|
| 2026-12-12 | 6 (129) | 6 | 27853990969935360 (9,910) | 545 | 6 of 6 |
| 2026-12-13 | 6 (182) | 6 | 76344261094612006 (9,922) | 626 | 6 of 6 |
| 2026-12-14 | 6 (212) | 6 | 7757239901661165878 (9,931) | 733 | 6 of 6 |

*Backfill comparison:*

| Gold table | Rows | SHA-256 (first 12), before = after | Snapshot written by the backfill |
|---|---|---|---|
| `claims_analytics` | 304 | `4a08099f3e03` | 1679080170936965764 |
| `customer_360` | 9,871 | `268a208f81d9` | 7458448260291972568 |
| `monthly_revenue` | 185 | `ad46ad9e16ee` | 6004944985073863497 |
| `monthly_revenue_v2` | 185 | `7641351d7f0b` | 8809443259156450121 |
| `payment_delinquency` | 3,051 | `4d03fa0e35eb` | 5130034277532913954 |
| `policy_performance` | 185 | `ee4f894e4e0d` | 418078393369929884 |

*The backfill's own reconciliation task skipped all 6 tests, because Trino was not running, and still reported success. The suite passed 6 of 6 when run afterwards with Trino up. The task now fails when Trino is down.*

*CI: the full run, `integration` job included, passed on `main` at `9c44923` on 2026-12-17 ([run 21](https://github.com/SoSereysokbotra/Nexus-Backend/actions/runs/49988952434)). It was the first full run since M1. The first attempt (run 19) failed: the job never loaded payments, which the CDC stream has fed since M4, so the gate blocked Gold. Two more defects in the job and a coverage gate pulled under 80% by the NiFi proof of concept were fixed at the same time. **M5 is done.***

### M6 — Enterprise Operations
**Tasks**
- Prometheus, Grafana, Alertmanager and exporters; metrics and alerts from Section 12 (including Spring Boot service metrics); structured logging; integration and E2E suites in CI; chaos tests F1–F13 (using the services' `chaos` profile); NiFi vs Python comparison ADR. *The ADR was delivered in M5 (ADR-026).*
- `data-api-service` (§7.6): Gold endpoints, dataset catalogue, platform endpoints for the dashboard, API-key roles with PII masking, caching, OpenAPI contract.
- `customer-service` `/v2` with strict email validation; v1 deprecation exercised per §11.
- Optional: thin React management dashboard on top of the Data API. *Built first, in its own repository (§12.5); M6 connects it.*
- Apache Superset for self-service BI on Gold (after monitoring; v0.26): its own `bi` compose profile and metadata database; connects to Trino as the user `superset`, which `infrastructure/trino/rules.json` allows `SELECT` on `lake.gold` only. Trino has no authentication on the laptop, so the user name is declared by the client: the rule prevents mistakes, not attacks. Two logins from `.env`: `admin`, and `analyst` with a read-only role (view dashboards and explore Gold; no database, dataset or user administration). One example dashboard (revenue and claims) is exported to `infrastructure/superset/` and imported at start. Host port on 127.0.0.1 only; memory measured and recorded in §15.2; it is not run together with `streaming` and `spark`.

**Acceptance criteria**
- [x] Every alert in Section 12.2 is triggered at least once by a test or chaos scenario, with a screenshot or log as evidence. *Done in M6: 11 of 15 fired live in `edl-chaos`; `PipelineStale`, `PipelineSlow`, `ConsumerLagHigh` and `JvmMemoryHigh` by promtool rule tests only (table in `rb-monitoring.md`).*
- [x] Seven Grafana dashboards provisioned as code. *Done in M6: `infrastructure/monitoring/grafana/dashboards/01…07`, provisioned read-only into folder EDL (§12.4). Checked again on 2026-12-22 on a fresh monitoring stack: Grafana's API lists all seven in EDL, provisioned, with no provisioning errors, and `scripts/check_dashboards.py` ran all 54 panel queries without an error, including the new object-storage panel.*
- [x] All thirteen failure scenarios executed, with outcomes recorded in `docs/runbooks/`. *Done in M6 (2026-12-22), chaos groups 1–4 in `tests/chaos/`.*
- [x] Data API: `/v1/customers/{id}/360` p95 measured on warm and cold cache and reported; the `analyst` role never receives unmasked PII (test); every PII access appears in the audit log. *`tests/e2e/test_data_api.py` in the E2E suite (2026-12-22, 9,870 customers, 200 read): p95 465 ms cold and 9.8 ms warm (targets 2 s and 300 ms); no personal value in 227 `analyst` answers over every GET endpoint; `support_agent` got Silver's email; all 651 `/360` reads in the audit log, none with an email. `CustomerAuditTest` covers cached, refused and failed reads. The run found and fixed a `503` from the platform summary on a lake whose stream tables did not exist yet (§7.6 Streams). Suite: 40 tests in 12.1 min, at most 2.5 GiB.*
- [x] Coverage ≥ 80% on the target packages; E2E suite green. *E2E part done in M6 (2026-12-22): `scripts/run_e2e.py` passed locally, 9 tests in 9.3 min, at most 2.1 GiB: the seven reconciliation tests, the DQ manifest test, and a rebuild of Silver and Gold that left all 16 tables' row counts and checksums unchanged (`quarantined_at` aside: it records the last write, by design). Coverage: `processing/common/` 100% with unit tests (2026-12-22; gate in the `python` job); `ingestion/` 78% with unit tests alone, gated at 80% in the `integration` job together with the integration tests. Confirmed on GitHub on 2026-12-23: the full CI run passed at `eaf99ec`, both coverage gates and the services' `verify` included ([run 43](https://github.com/SoSereysokbotra/Nexus-Backend/actions/runs/51383451780)), and the E2E suite passed at `acd982a` in 15.5 min ([run 2](https://github.com/SoSereysokbotra/Nexus-Backend/actions/runs/51376128784)); only one unit test file differs between the two commits. Earlier runs that day failed: CI 39 timed out on the Hive download and CI 41 stopped on a test file that needs PySpark, both fixed; the first nightly E2E lost its connection to Docker's build engine, which did not happen again. **M6 is done.***
- [x] A demo script exists that shows a live CDC event moving from Postgres to Gold, plus a recovery from a failure, in under 10 minutes. *Done in M6 (2026-12-22): [demo.md](../runbooks/demo.md) and `scripts/demo.py`. A payment completed through the Payment service reached Silver in 39.3 s and 29.7 s and Gold in 75.1 s and 73.0 s; the stream was killed, a second payment waited in Kafka and arrived once after the restart (no duplicate). Whole demo 3.9 and 3.1 min in two rehearsals; preparing the lake takes about 8 min beforehand.*
- [x] Superset (`bi` profile) shows the example dashboard after a fresh start; the `superset` Trino user is refused on Silver and Bronze (test); the `analyst` login cannot change the database connection or datasets. *`tests/e2e/test_superset.py` in the E2E suite (2026-12-22), through Superset's API on a metadata database created by that run: the dashboard has its five charts, and every chart's query answers with rows for `admin` and for `analyst`; total net revenue (40,506,261.77) and total claims (1,885) equal Gold in Trino; the `analyst` gets `403` when editing the database or a dataset, deleting a dataset or running SQL Lab; the `superset` Trino user reads Gold and is refused `silver.customers`, `silver.claims` and the `system` catalog. The E2E lake has no Bronze table in Trino, so the Bronze rule is checked by `tests/unit/test_trino_rules.py` and was checked live on 2026-12-21 (rb-superset.md). The charts were not looked at in a browser in this run. Suite: 47 tests in 11.8 min, at most 2.65 GiB.*

### M7 — Hadoop and Cloud
**Tasks**
> **Owner decision (2026-12-22):** the Azure deployment and the 50M benchmark are postponed; their boxes stay open. HDFS, YARN and HiveServer2 are built as ADR-027 (accepted 2026-12-23) decides, from a spike that ran all three on the laptop.

- HDFS + YARN deployment; run Spark on YARN against HDFS; HiveServer2 over the same tables; deploy selected components to Azure (ADLS Gen2, Azure Databricks or Spark on VM, Key Vault); 50M-row benchmark.

**Acceptance criteria**
- [x] The same Gold pipelines run against HDFS with only a configuration change. *`scripts/run_hdfs.py` (2026-12-22, laptop, `seed --size small`): one Bronze in the object store; Silver and Gold built on the object store with Spark local, then again on HDFS with Spark on YARN. The only changes: `LAKE_ROOT_SILVER`, `LAKE_ROOT_GOLD`, `LAKE_ROOT_PLATFORM` (HDFS paths), `HIVE_METASTORE_URI` (the HDFS lake's metastore) and `SPARK_MASTER=yarn` (with an executor size that fits the NodeManager). All 16 Silver and Gold tables equal on both: row count and a content checksum (`quarantined_at` aside). 15.0 min, at most 1.69 GiB at the checkpoints. Each YARN job takes about a minute longer to start, because Spark uploads its jars to HDFS. Evidence: `docs/runbooks/evidence/m7-hdfs/`.*
- [x] Hive queries return the same results as Trino for the Gold tables. *`tests/e2e/test_hive.py` in the E2E suite (2026-12-22): all seven Gold tables read in full through HiveServer2 (Beeline in the container) equal Trino's rows, value by value (1,885 to 9,870 rows each); `count(*)` and one sum per table equal too. Suite: 49 tests in 11.6 min, at most 2.95 GiB. Evidence: `docs/runbooks/evidence/m7-hive/`.*
- [ ] Azure deployment documented (architecture, costs incurred, teardown procedure).
- [ ] 50M-row benchmark published with full environment details.

---

## 19. Glossary

| Term | Meaning |
|---|---|
| CDC | Change data capture: streaming row-level changes from a database's transaction log |
| LSN | Log sequence number: PostgreSQL's position in the write-ahead log, which orders changes |
| WAL | Write-ahead log |
| Replication slot | Postgres object that retains WAL until a consumer (Debezium) confirms it has read it |
| Medallion | Bronze (raw) → Silver (clean) → Gold (business) layering |
| Watermark (batch) | Highest `updated_at` already ingested for a source entity |
| Watermark (streaming) | Spark's event-time threshold for late data |
| Idempotent | Running an operation more than once has the same effect as running it once |
| DLQ | Dead-letter queue: where unprocessable messages go, so they can be inspected |
| Quarantine | Lake area holding records that failed DQ, with reasons |
| AQE | Adaptive Query Execution: Spark's runtime plan optimization |
| SCD2 | Slowly changing dimension Type 2: history kept as versioned rows |
| Transactional outbox | Pattern where a service writes its business change and an event row in the same database transaction; a CDC tool then publishes the event, avoiding lost or phantom events |
| Outbox Event Router | Debezium transform that turns outbox-table rows into clean business events on Kafka |
| Keyset pagination | Paging by "after this sort key" (a cursor) instead of `OFFSET`; stable while data changes |
| Flyway | Database migration tool that versions schema changes as ordered SQL scripts |
| Actuator / Micrometer | Spring Boot's health/management endpoints and metrics library (exports to Prometheus) |
