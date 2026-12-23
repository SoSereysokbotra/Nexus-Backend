# ADR-027: Hadoop and Hive on the laptop for M7; Azure and the 50M benchmark postponed

| | |
|---|---|
| **Status** | Accepted (2026-12-23) |
| **Date** | 2026-12-22 |
| **Decided by** | Project owner (M7 kickoff), from the spike below |
| **Related** | ADR-003 (Iceberg), ADR-010 (Trino first, HiveServer2 in M7, Hive Metastore 3.1.3), ADR-024 (bucket per layer) |
| **Spec references** | §15.2, §15.4.1, §15.4.2, §18 M7 of the [technical specification](../architecture/technical-specification.md) |

## Context

M7 asks for four things: the Gold pipelines on HDFS with only a configuration change, Hive
answering like Trino for the Gold tables, an Azure deployment, and a 50M-row benchmark. The
owner decided on 2026-12-22 to postpone the Azure deployment, and with it the 50M benchmark,
which Q7 placed on a temporary cloud VM. The first two run on the laptop.

The stack fixes most versions already: Spark 4.1.4 carries the Hadoop 3.4.2 client and
Iceberg 1.12.0, and the shared catalog is Hive Metastore 3.1.3 (ADR-010). The open questions
were which Hadoop runs HDFS and YARN, and whether any Hive can read our Iceberg tables.

## What the spike showed (2026-12-22, throwaway project `edl-m7spike`, removed)

| Question | Result |
|---|---|
| Can Hive 3.1.3 read Iceberg tables? | The last Iceberg Hive runtime is **1.7.2**, built for Java 11; Hive 3.1.3 runs only on Java 8. **1.6.1** is built for Java 8. With it, HiveServer2 3.1.3 read tables that Spark wrote with Iceberg 1.12 (format v2, an overwrite, a MERGE, a partition filter): the same rows as Spark and Trino. |
| What else did Hive need? | Hive's own `zstd-jni` 1.3.2 clashes with the runtime's 1.5.0 (our Parquet is zstd): removed. Aggregates need Hive's local MapReduce runner: five Hadoop 3.1.0 jars, and vectorized execution off (Hive's vectorized Parquet reader needs native zstd in libhadoop). |
| How does Hive find a table? | Only if the table was committed with `engine.hive.enabled`; then the metastore entry names Iceberg's storage handler. A table that got the property later (one more commit) was read too. **Trino still reads such tables**, with the same answers. |
| Docker names | Hive 3's metastore client turns `hive-metastore` into its full reverse-DNS name, `…hive-metastore-1.<project>_default`, and refuses the `_`. Writing the metastore's address into HiveServer2's own `/etc/hosts` at start fixes it. |
| HDFS | Apache Hadoop **3.4.2** (`apache/hadoop:3.4.2-lean`, Java 11), the same release as Spark's client. Spark wrote and read an Iceberg table on `hdfs://` through Hive Metastore 3.1.3, MERGE included. |
| YARN | A Spark 4.1.4 job ran as a YARN application: the executor in the NodeManager read an S3 table, ran a Python function and wrote to HDFS. The NodeManager image needs Java 21 and Python 3.12 for Spark's executors; they are copied from `edl/spark:dev`. |
| Memory | Idle: NameNode 161 MiB, DataNode 141 MiB, ResourceManager 239 MiB, NodeManager 194 MiB; HiveServer2 about 700 MiB after queries. |

## Decision

1. **Postponed by the owner (2026-12-22):** the Azure deployment and the 50M benchmark. Their
   M7 boxes stay open until the owner restarts them.
2. **`hadoop` profile:** NameNode, DataNode, ResourceManager and NodeManager from
   `apache/hadoop:3.4.2-lean`, pinned by digest. The NodeManager image adds Java 21 and the
   Spark image's Python 3.12 environment. One replica, local volumes, limits of 512 MiB
   (NameNode, DataNode), 640 MiB (ResourceManager) and 2.25 GiB (NodeManager, of which
   1,792 MB for YARN containers). It does not run with `apps`, `streaming`, `monitoring` or `bi`.
3. **Gold on HDFS is a configuration change:**
   - Optional `LAKE_ROOT_SILVER`, `LAKE_ROOT_GOLD` and `LAKE_ROOT_PLATFORM` replace
     `s3a://<bucket>` for that layer (for example `hdfs://namenode:8020/silver`). Unset, nothing
     changes. Bronze stays on the object store, because ingestion writes it through the S3 API
     (§15.4.1).
   - `SPARK_MASTER=yarn` runs a job on YARN; the Spark launcher adds the YARN settings.
   - The HDFS lake has its own catalog: a second metastore, `hive-metastore-hdfs`, on its own
     database, chosen with `HIVE_METASTORE_URI`. One metastore cannot hold two `silver`
     namespaces in two places.
   - A driver script builds Bronze once, then Silver and Gold on the object store and again on
     HDFS (on YARN), and compares every Silver and Gold table: row count and a content checksum
     computed by Spark, with `quarantined_at` left out as in the E2E suite.
4. **`hive` profile:** HiveServer2 3.1.3, built from the metastore image with the Iceberg 1.6.1
   Hive runtime, the five MapReduce jars, without `zstd-jni` 1.3.2. It uses local MapReduce,
   vectorization off, and the `/etc/hosts` fix. It reads the object-store lake through the same
   metastore as Trino, with Trino's read-only storage key: both are query engines with the same
   read rights (§6.1), so no new identity is needed. 1 GiB limit.
5. **Spark commits every Iceberg table with `iceberg.engine.hive.enabled=true`**, so Hive can
   see it. The setting changes only the metastore entry; Spark and Trino read as before.
6. **Hive is checked in the E2E suite:** every Gold table read in full through HiveServer2
   (Beeline in the container) equals the same table read through Trino, plus one aggregate per
   table.

## Consequences

**Positive**
- Nothing in the pipelines changes but where a layer lives and where Spark runs.
- One Hadoop release on both sides of HDFS and YARN, the one Spark already speaks.
- Hive and Trino answer from the same catalog and the same files.

**Negative / risks**
- Hive 3.1.3 and the 1.6.1 runtime are old and no longer maintained. They are the newest pair
  that runs on the Hive Metastore 3.1.3 we must keep (ADR-010). They are a comparison engine
  only; nothing serves users through Hive.
- The 1.6.1 runtime read format v2 tables written by copy-on-write. Delete files and format v3
  were not tried; the platform does not write them today.
- Hive's MapReduce runs in local mode inside HiveServer2, not on YARN: enough for Gold's size,
  not for large data.
- The Hadoop containers' limits add up to about 4.9 GiB, close to the 5.8 GiB Docker VM. Measured
  use is much lower (at most 1.69 GiB at the driver script's checkpoints, 2026-12-22), but the
  `hadoop` profile must not run next to `apps`, `streaming`, `monitoring` or `bi`.
- Each Spark job on YARN starts about a minute later, because Spark uploads its jars to HDFS
  for every application. Fine for a comparison run; a shared jar archive would remove it.

## Verification (M7 acceptance criteria 1 and 2)

- The driver script's comparison: every Silver and Gold table equal on HDFS and on the object store.
  *Met on 2026-12-22: all 16 tables equal (`scripts/run_hdfs.py`, 15.0 min).*
- The E2E Hive test: every Gold table equal in Hive and Trino.
  *Met on 2026-12-22: all 7 Gold tables, row by row (`tests/e2e/test_hive.py`, 49 tests passed).*

## Alternatives considered

| Option | Why not chosen |
|---|---|
| Iceberg Hive runtime 1.7.2 | Built for Java 11; Hive 3.1.3 runs on Java 8 only |
| HiveServer2 4.x (Iceberg built in) | Its metastore client is not known to work with Hive Metastore 3.1.3, and the metastore cannot move to 4.x (ADR-010) |
| Hadoop 3.3.6 or 3.5.0 | Not the release Spark's client is built with; 3.5.0 also needs Java 17 |
| Hive on YARN (MapReduce or Tez) | Hive 3.1.3 is built for Hadoop 3.1; on a 3.4 cluster it needs more jar fixes, for no gain at Gold's size |
| Gold on HDFS by copying Silver there | Would not show the Silver and Gold pipelines running on HDFS |
