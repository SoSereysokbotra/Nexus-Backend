# Data dictionary

What every published table in the lake holds, column by column, and what a value means. The
design behind it is in the [technical specification](../architecture/technical-specification.md)
(§6, §7, §8); this dictionary describes the tables **as built**, and calls out where the build
differs from the spec.

| Page | Tables |
|---|---|
| [Silver](silver.md) | `silver.customers`, `silver.country_region`, `silver.policies`, `silver.payments`, `silver.claims`, `silver.claim_status_events`, `silver.policy_events`, `silver.quarantine_<entity>` |
| [Gold](gold.md) | `gold.customer_360`, `gold.monthly_revenue_v2`, `gold.claims_analytics`, `gold.policy_performance`, `gold.payment_delinquency`, and the superseded `gold.monthly_revenue` (v1) |

## Conventions (all layers)

- **Where a table lives.** Every table is an Apache Iceberg table (format version 2) in the
  catalog `lake`: `lake.silver.<table>` is stored under `s3a://silver/<table>/`, and
  `lake.gold.<table>` under `s3a://gold/<table>/` (§6.1). Query it by name, never by path.
- **Time.** Every timestamp is UTC (§4.1). A `date` has no time zone; a "month" is a UTC month,
  stored as its first day (`2026-12-01`).
- **Money.** Silver money is `decimal(12,2)` in USD, the single currency of the platform
  (ADR-013). Gold sums are `decimal(18,2)`. No money column is ever a float.
- **Enum codes** are upper-case strings (`ACTIVE`, `COMPLETED`, `AUTO`).
- **Nullability.** Iceberg declares every column nullable. Whether a value may be empty is the
  source contract's promise (`contracts/<source>/<entity>.yaml`), and the data-quality rules
  (§8, `data-quality/rules/<entity>.yaml`) are what enforce it. The **Null** column in these pages
  is the contract's promise, not the storage type.
- **Snapshots.** Every load is an Iceberg commit, so an earlier state of a table can be read with
  time travel (`FOR VERSION AS OF`, `FOR TIMESTAMP AS OF`) for as long as its snapshots are kept
  (7 days, §6.6).

## Glossary

| Term | Meaning |
|---|---|
| Business key | The column(s) a row is unique on, e.g. `customer_id`. Silver merges on it. |
| Source version | `_source_version`: an integer that orders the versions of one record. For a database row it is its `updated_at` in microseconds since 1970-01-01 UTC; for a CDC payment row it is the source LSN; for an outbox event, the event id; for a reference-file row, its ingestion time in microseconds (§5.3, §5.5). |
| Batch | One extraction run of one entity into Bronze, identified by `_batch_id` and listed in `platform_meta.batch_runs`. |
| Quarantine | Where a record version that fails an `error` rule goes instead of the Silver table (§8.4). |
| Orphan | A row whose logical reference (e.g. a policy's `customer_id`) is not in Silver. Counted, never deleted (§8.3). |
| DQ gate | The check before a Gold publish: if an input's share of quarantined rows is over 5%, Gold is not published (§8.5). |

## Where the quality results are

Every Silver run records, per rule, how many rows passed and failed in
`platform_meta.dq_results` (one row per run and rule), and the run itself in
`platform_meta.silver_runs` (`rows_upserted`, `rows_quarantined`, `rows_dropped`, status). The
rules and their severities are listed with each table in [Silver](silver.md).
