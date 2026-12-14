# ADR-010: Trino as the first SQL engine, Hive Metastore as the shared Iceberg catalog

| | |
|---|---|
| **Status** | Accepted |
| **Date** | 2026-12-14 |
| **Decided by** | Project owner (M3 kickoff) |
| **Spec references** | §3.1, §7.4, §7.6, §15.2, §15.4.2 of the [technical specification](../architecture/technical-specification.md) |

## Context

Silver and Gold are Iceberg tables (ADR-003). Spark writes them, and from M3 analysts and
`data-api-service` must read them with SQL. Both engines need one catalog that says which
tables exist and where their current metadata is, so a table Spark commits is the table a
query sees. The catalog was built in M2 for Spark; M3 adds the query engine.

## Decision

1. **Hive Metastore 3.1.3** (on its own PostgreSQL) is the single Iceberg catalog, `lake`,
   shared by Spark and Trino. Not 4.x: Iceberg's Hive client calls the Thrift method
   `get_table`, which Hive 4 removed (§15.4.2).
2. **Trino** (single node, `query` profile) is the first SQL engine, reading Iceberg through
   the same metastore and the S3 API, with a read-only identity (bronze, silver, gold;
   §6.1).
3. **HiveServer2** comes later, in M7, as a second engine over the same catalog.

## Consequences

**Positive**
- One catalog: a Spark commit is visible to Trino at once, with no copy or sync step.
- Trino is the engine `data-api-service` uses over JDBC (ADR-022), so M3 builds that path.
- The Hive Metastore is the most widely supported Iceberg catalog, and it is what HDFS and
  Hive in M7 expect.

**Negative / risks**
- The metastore is pinned to 3.1.x, an old line, because of the Hive 4 incompatibility. A
  move to an Iceberg REST catalog is the way out if that ever blocks an upgrade.
- Trino adds about 1.5–2 GB of memory, so the `query` profile does not run with everything
  else on a 16 GB laptop (§15.2).

## Verification (Milestone 3 acceptance criteria)

- Every Gold dataset built by Spark is queryable from Trino by its catalog name.
- Trino's identity can read Silver and Gold and cannot write them (§6.1).

## Alternatives considered

| Option | Why not chosen |
|---|---|
| Iceberg REST catalog / Nessie | Newer and lighter, but less familiar to Hive-based platforms, and M7 adds Hive anyway |
| Hive only (HiveServer2 from the start) | Slower interactive SQL and a heavier server; Trino is the common choice for lake queries |
| Hive Metastore 4.x | Removed `get_table`, which the Iceberg and Spark Hive clients still call |
