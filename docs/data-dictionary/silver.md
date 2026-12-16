# Silver tables

Silver is the cleaned, current state of each source entity: **one row per business key**, holding
the newest version the lake has received (§7.1). It is built from Bronze by
`processing/silver/build.py`; the per-table definitions are in `processing/silver/specs.py`.

## How a Silver table is loaded

1. **Read** the Bronze batches the table does not hold yet (`--full` reads all of them).
2. **Deduplicate**: keep each business key's highest `_source_version`.
3. **Standardize** (§7.1): trim strings, lower-case emails, upper-case enum codes, cast to the
   contract's types. What each column gets is in its table below.
4. **Check** the rows against the entity's rules (§8). A row that fails an `error` rule goes to
   `silver.quarantine_<entity>` and **not** into the table. A `warn` rule only counts.
5. **Merge** the passing rows into the table on the business key. A row is replaced only by a
   **newer** source version (`s._source_version > t._source_version`), so running the same
   batches again, in any order, gives the same table (§10.1).

`--tables all` builds `country_region`, `customers`, `policies`, `payments`, `claims` in that order,
because the reference rules of `customers`, `policies` and `payments` read the table built
before them.

## Columns every Silver table has

These five come after the source columns (§7.1). `silver.claim_status_events` has only
`_source_version` and `_last_updated_at` (see its table).

| Column | Type | Meaning |
|---|---|---|
| `_source_version` | bigint | The version of the source record this row holds (see the [glossary](README.md#glossary)). The merge only ever moves it forward. |
| `_first_seen_at` | timestamp | When the lake first landed this business key: the Bronze ingestion time of the version that inserted the row. Never changed by a later merge. |
| `_last_updated_at` | timestamp | When the source last changed the record: its `updated_at`. For reference data, which has no `updated_at`, it is the ingestion time of the version held. |
| `_last_batch_id` | string | The Bronze batch the held version came from; joins to `platform_meta.batch_runs.batch_id`. |
| `_is_deleted` | boolean | `true` when the source soft-deleted the record (`deleted_at` is set). The row stays in Silver. Always `false` for tables whose source has no soft delete (`country_region`, `payments`, `claims`). |

**Deleted records stay.** A soft-deleted customer or policy keeps its row with
`_is_deleted = true`; filter on `NOT _is_deleted` for live records.

---

## `silver.customers`

One row per customer, from the CRM (`crm.customers`, §4.2). Not partitioned (small dimension, §6.4).

| Column | Type | Null | Meaning | Standardization |
|---|---|---|---|---|
| `customer_id` | bigint | no | **Business key.** The CRM's id. | |
| `first_name` | string | no | | trimmed |
| `last_name` | string | no | | trimmed |
| `email` | string | yes | Contact email. The CRM v1 API does not validate it, so invalid addresses are caught here (CUS-002). | trimmed, lower-cased |
| `phone` | string | yes | Contact phone number. | normalized to E.164 when parseable; trimmed original otherwise |
| `date_of_birth` | date | yes | | |
| `address_line` | string | yes | | trimmed |
| `city` | string | yes | | trimmed |
| `country_code` | string | yes | ISO 3166-1 alpha-2; joins to `silver.country_region`. | trimmed, upper-cased |
| `registration_date` | date | no | The day the customer registered. | |
| `created_at` | timestamp | no | When the CRM created the record. | |
| `updated_at` | timestamp | no | When the CRM last changed it. | |
| `deleted_at` | timestamp | yes | Set when the customer was soft-deleted. | |
| `_dq_phone_valid` | boolean | yes | Whether `phone` normalized to E.164 (`null` when `phone` is null). | |
| `_dq_orphan` | boolean | no | `true` when `country_code` is missing from `silver.country_region`; re-checked on subsequent runs (§8.3). | |
| + the five Silver columns | | | | |

| Rule | Severity | Check |
|---|---|---|
| CUS-001 | error | `customer_id`, `first_name`, `last_name` and `registration_date` are present. |
| CUS-002 | error | `email` is a valid address after normalization, when present. |
| CUS-003 | error | Aged 18 to 110 at `registration_date`, and born in the past. |
| CUS-004 | warn | `country_code` is in `silver.country_region`. |
| CUS-005 | warn | No email on two live (not deleted) customers. |

## `silver.country_region`

One row per country: reference data delivered as files (`external.country_region`, §5.5). The
newest valid delivery wins. Not partitioned.

| Column | Type | Null | Meaning | Standardization |
|---|---|---|---|---|
| `country_code` | string | no | **Business key.** ISO 3166-1 alpha-2. | trimmed, upper-cased |
| `country_name` | string | no | | trimmed |
| `region` | string | no | UN M49 region, e.g. `Europe`. | trimmed |
| `sub_region` | string | yes | UN M49 sub-region, e.g. `Western Europe`. | trimmed |
| + the five Silver columns | | | `_last_updated_at` is the file's ingestion time. | |

| Rule | Severity | Check |
|---|---|---|
| EXT-002 | error | `country_code` is an upper-case ISO alpha-2 code and `region` a UN M49 region. |

A malformed file never reaches Bronze; it is rejected whole at ingestion (EXT-001, §5.5).

## `silver.policies`

One row per policy (`policy.policies`, §4.3). Not partitioned (small dimension, §6.4).

| Column | Type | Null | Meaning | Standardization |
|---|---|---|---|---|
| `policy_id` | bigint | no | **Business key.** | |
| `policy_number` | string | no | Unique business number, e.g. `POL-2026-000123`. | trimmed |
| `customer_id` | bigint | no | The policy holder; logical reference to `silver.customers` (no foreign key). | |
| `policy_type` | string | no | `AUTO`, `HOME`, `HEALTH`, `LIFE`, `TRAVEL`. | trimmed, upper-cased |
| `premium_amount` | decimal(12,2) | no | Premium per billing period, USD. | |
| `billing_frequency` | string | no | `MONTHLY`, `QUARTERLY`, `ANNUAL`. | trimmed, upper-cased |
| `start_date` | date | no | First day of cover. | |
| `end_date` | date | no | Last day of cover. | |
| `status` | string | no | `PENDING`, `ACTIVE`, `LAPSED`, `CANCELLED`, `EXPIRED`. | trimmed, upper-cased |
| `created_at` | timestamp | no | | |
| `updated_at` | timestamp | no | | |
| `deleted_at` | timestamp | yes | Set when the policy was soft-deleted. | |
| `_dq_orphan` | boolean | no | `true` when `customer_id` is missing from `silver.customers`; re-checked on subsequent runs (§8.3). | |
| + the five Silver columns | | | | |

| Rule | Severity | Check |
|---|---|---|
| POL-001 | error | `premium_amount > 0`. |
| POL-002 | error | `end_date >= start_date`. |
| POL-003 | error | `policy_type`, `status` and `billing_frequency` are contract enum codes. |
| POL-004 | warn | `customer_id` is in `silver.customers` (orphan, §8.3). |

## `silver.payments`

One row per billed instalment and its settlement (`payment.payments`, §4.4). Partitioned by
`months(due_date)`, the billing month (§6.4). Loaded from batch Bronze until CDC arrives in M4.

| Column | Type | Null | Meaning | Standardization |
|---|---|---|---|---|
| `payment_id` | bigint | no | **Business key.** | |
| `policy_id` | bigint | no | Logical reference to `silver.policies`. | |
| `customer_id` | bigint | no | Logical reference to `silver.customers` (denormalized at the source). | |
| `amount` | decimal(12,2) | no | Always positive, USD. A refund is a `status`, not a negative amount. | |
| `currency` | string | no | Always `USD`. | trimmed, upper-cased |
| `due_date` | date | no | When the instalment is due; never changes. | |
| `payment_date` | timestamp | yes | When the money arrived. Set when the payment completes, and kept when it is later refunded. | |
| `method` | string | yes | `CARD`, `BANK_TRANSFER`, `DIRECT_DEBIT`. | trimmed, upper-cased |
| `status` | string | no | `PENDING`, `COMPLETED`, `FAILED`, `REFUNDED`. The current state only: a refunded payment shows `REFUNDED`, not `COMPLETED`. | trimmed, upper-cased |
| `created_at` | timestamp | no | | |
| `updated_at` | timestamp | no | | |
| `_dq_orphan` | boolean | no | `true` when `policy_id` is missing from `silver.policies`; re-checked on subsequent runs (§8.3). | |
| + the five Silver columns | | | `_is_deleted` is always `false` (no soft delete at this source). | |

| Rule | Severity | Check |
|---|---|---|
| PAY-001 | error | `amount > 0`. |
| PAY-002 | error | `currency = 'USD'` (ADR-013). |
| PAY-003 | error | A `COMPLETED` payment has a `payment_date`. |
| PAY-004 | warn | `policy_id` is in `silver.policies` (orphan, §8.3). |

## `silver.claims`

One row per claim (`claims.claims`, §4.5), flattened out of the MongoDB document that Bronze
keeps in `_raw_document`. Partitioned by `months(filed_at)` (§6.4).

| Column | Type | Null | Meaning | Standardization |
|---|---|---|---|---|
| `_id` | string | no | **Merge key.** The MongoDB ObjectId as 24 hex characters. | |
| `claim_id` | string | no | Business number, e.g. `CLM-2026-004512`; one row per claim. | trimmed |
| `customer_id` | bigint | no | Logical reference to `silver.customers`. | |
| `policy_id` | bigint | no | Logical reference to `silver.policies`. | |
| `claim_type` | string | no | Depends on the policy type, e.g. AUTO: `COLLISION`, `THEFT`, `GLASS`. | trimmed, upper-cased |
| `incident_date` | date | no | The day the incident happened. | |
| `filed_at` | timestamp | no | When the claim was filed. | from the document's `$date` |
| `claim_amount` | decimal(12,2) | no | Amount claimed, USD. | from `$numberDecimal` |
| `approved_amount` | decimal(12,2) | yes | Amount approved; empty until a decision. | from `$numberDecimal` |
| `status` | string | no | `SUBMITTED`, `UNDER_REVIEW`, `APPROVED`, `PAID`, `REJECTED`. | trimmed, upper-cased |
| `status_history` | string (JSON) | no | Every status change, oldest first: `[{"status": "...", "at": "2026-11-29T10:15:00.000Z"}]`. The same events, one per row, are in `silver.claim_status_events`. | statuses upper-cased, times as ISO 8601 UTC |
| `adjuster` | string (JSON) | yes | `{"id": ..., "name": ...}`; empty until the claim is reviewed. | |
| `documents` | string (JSON) | no | `[{"type": ..., "uri": ...}]`; `[]` when there are none. | |
| `updated_at` | timestamp | no | When the claims system last changed the document. | |
| `closed_at` | timestamp | yes | **Derived.** The first time the claim reached `APPROVED`, `REJECTED` or `PAID`; empty while it is open. Used for processing time, `closed_at − filed_at` (§2.1 Q4). | |
| + the five Silver columns | | | `_is_deleted` is always `false`. | |

| Rule | Severity | Check |
|---|---|---|
| CLM-001 | error | `claim_amount > 0`. |
| CLM-002 | error | `approved_amount <= claim_amount`, when present. |
| CLM-003 | error | `incident_date` is not after `filed_at`. |
| CLM-004 | warn | `status_history` is a valid lifecycle: `SUBMITTED → UNDER_REVIEW → (APPROVED → PAID) \| REJECTED`, ending at the current `status`. |

## `silver.claim_status_events`

One row per status change of a claim (§7.2), built from the claim's history in the same run as
`silver.claims`. Not partitioned. Only claims that pass their `error` rules get events.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `claim_id` | string | no | **Key, part 1.** Joins to `silver.claims.claim_id`. |
| `sequence` | int | no | **Key, part 2.** Position in the history, starting at 1. |
| `status` | string | no | The status the claim moved to, upper-cased. |
| `changed_at` | timestamp | no | When it moved. |
| `_source_version` | bigint | no | The claim version the event was last refreshed from. |
| `_last_updated_at` | timestamp | no | That claim version's `updated_at`. |

For a claim that passes CLM-004, event `1` is `SUBMITTED` and the last event (highest
`sequence`) has the claim's current `status`. CLM-004 is a `warn` rule, so a claim that fails it
is still loaded, and its events are as the source recorded them.

## `silver.policy_events`

One row per policy domain event from the transactional outbox (spec §4.3, §5.2, §7.2;
ADR-020, ADR-025). Append-only: it is a fact table, so an event is never updated or deleted.
Written by `stream_policy_events` from `bronze.policy_events`; partitioned by
`months(occurred_at)`. The event contract is `contracts/policy/policy_events.yaml` (v1).

| Column | Type | Null | Meaning |
|---|---|---|---|
| `event_id` | string | no | **Key.** Outbox row UUID; duplicate deliveries of the same id are dropped and counted by `EVT-001`. |
| `aggregate_id` | string | no | `policy_id` as text; the Kafka message key that keeps one policy's events ordered. |
| `event_type` | string | no | `PolicyCreated`, `PolicyActivated`, `PolicyLapsed`, `PolicyCancelled`, `PolicyExpired`, `PremiumChanged`. |
| `event_version` | int | no | Payload schema version; M4 supports version `1` only. |
| `policy_id` | bigint | yes | Policy identifier decoded from the v1 payload. |
| `customer_id` | bigint | yes | Logical reference to `silver.customers.customer_id`. |
| `policy_number` | string | yes | Policy business key from the payload. |
| `policy_type` | string | yes | Upper-cased policy type. |
| `premium_amount` | decimal(12,2) | yes | Premium from the payload. |
| `billing_frequency` | string | yes | Upper-cased billing frequency. |
| `start_date` | date | yes | Policy start date. |
| `end_date` | date | yes | Policy end date. |
| `old_status` | string | yes | Upper-cased status before the transition (`NULL` for `PolicyCreated`). |
| `new_status` | string | yes | Upper-cased status after the transition. |
| `effective_date` | date | yes | UTC date of the transition. |
| `occurred_at` | timestamp | no | When the service committed the outbox row. |
| `payload` | string (JSON) | no | The raw v1 payload as the service wrote it. |

Plus the five Silver columns of the previous section: `_source_version` is `1` (the merge is
guarded by `event_id`), `_first_seen_at` is the micro-batch ingestion time, `_last_updated_at` is
`occurred_at`, `_last_batch_id` is the streaming batch id, and `_is_deleted` is always `false`.

Rules (`data-quality/rules/policy_events.yaml`): `EVT-001` (`warn`) counts duplicate
`event_id`s that are dropped; `EVT-002` (`error`) quarantines an unknown event type or
version, or a missing required v1 field; `EVT-003` (`warn`) counts transitions that are not in
the policy state machine.

## `silver.quarantine_<entity>`

The record versions that failed at least one `error` rule (§8.4), one table per entity:
`quarantine_customers`, `quarantine_policies`, `quarantine_payments`, `quarantine_claims`,
`quarantine_country_region`. A quarantine table is created the first time its entity rejects a
row, so an entity that never rejected anything has none yet. Not partitioned.

| Column | Type | Meaning |
|---|---|---|
| `_record_id` | string | **Key.** The rejected record version (§5.3); joins to Bronze. |
| `_batch_id` | string | The Bronze batch it came in. |
| `_source_system` | string | e.g. `crm`. |
| `_source_entity` | string | e.g. `customers`. |
| `record` | string (JSON) | The record as Silver judged it: every contract column, after standardization. For claims it also holds the original document as `_raw_document`. |
| `failed_rules` | array&lt;string&gt; | The ids of every row-level rule it failed, e.g. `["CUS-002"]`. At least one is an `error` rule; a failed row-level `warn` rule (such as CLM-004) is listed too. |
| `failure_reasons` | array&lt;string&gt; | One reason per failed rule, in the same order, as `<rule id>: <description>`. |
| `quarantined_at` | timestamp | When it was (last) written here. |
| `resolution_status` | string | `OPEN` when written. Automatically updated to `FIXED_AT_SOURCE` when a newer valid version of the same business key enters Silver (§8.4); `ACCEPTED` and `IGNORED` may be set manually. |

Re-running the same batches does not add a row twice: a version already here is refreshed while
it is `OPEN`, and left alone once someone has resolved it (or once a corrected version resolves it).
