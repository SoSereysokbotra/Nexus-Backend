# Gold datasets

Gold holds the business metrics, built from Silver and joined across source systems (§7.4).
Each dataset's definition is the contract with the business (§2.1): a change to what a column
means is a new dataset version (`gold.<name>_v2` next to v1), not an edit in place.

The column definitions are in spec §7.4.1; this page explains them for a reader of the data.
Every dataset is published the same way, by `processing/gold/build.py --dataset <name>
--as-of <day>`:

- **DQ gate first (§8.5).** Each Silver input's latest committed run must have quarantined at
  most 5% of its rows, or the job prints `BLOCKED` and writes nothing.
- **One Iceberg commit.** The whole dataset is replaced (a daily snapshot replaces only its own
  `as_of_date` partition), so a reader never sees a half-built table.
- **The as-of date is recorded.** Every commit stores the day it answers for in the snapshot
  summary, `edl.as-of-date`; Trino shows it in `"<table>$snapshots"`.
- **Exclusions are counted.** The job's summary line says how many rows it left out and why
  (orphans, §8.3); records Silver quarantined never reach Gold.
- **Deleted records.** A customer or policy the source deleted is not counted as one, but
  lookups (a payment's or claim's policy type) use every Silver row, deleted or not.
- **Reconciled.** `tests/integration/gold/test_reconciliation.py` recomputes every dataset
  from the source databases and requires an exact match (M3).

| Dataset | Question | Grain |
|---|---|---|
| [`customer_360`](#goldcustomer_360) | Who is the customer, and where do they stand? (Q1) | one row per customer |
| [`monthly_revenue_v2`](#goldmonthly_revenue_v2) | Money received per month and insurance type (Q2) | month × policy type |
| [`claims_analytics`](#goldclaims_analytics) | Claims volume, approvals and processing time (Q3, Q4) | filing month × policy type × claim type |
| [`claim_outcomes`](#goldclaim_outcomes) | The claims behind `claims_analytics`, for totals across its rows | one row per claim |
| [`policy_performance`](#goldpolicy_performance) | Coverage, premium and loss ratio per month | month × policy type |
| [`payment_delinquency`](#goldpayment_delinquency) | Which payments are overdue today, and how long? (Q5) | one row per overdue payment, per day |

## `gold.monthly_revenue_v2`

**How much money did the company receive each month, by type of insurance?** (§2.1 Q2)

| | |
|---|---|
| Table | `lake.gold.monthly_revenue_v2`, stored under `s3a://gold/monthly_revenue_v2/` |
| Dataset version | v2 (replaces [v1](#goldmonthly_revenue-v1-superseded)) |
| Owner | Data Engineering |
| Grain | One row per (`revenue_month`, `policy_type`) in which a payment was received |
| Key | `revenue_month`, `policy_type` |
| Partitioning | none (one row per month and type, a few hundred rows) |
| Inputs | `silver.payments`, `silver.policies` |
| Built by | `processing/gold/build.py --dataset monthly_revenue_v2`; the definition is in `processing/gold/monthly_revenue_v2.py` |
| Refresh | On demand (`processing/gold/build.py`): recomputes current/unpublished months and preserves previously published closed months before `as_of`'s month (`--full` recomputes all months). Daily scheduling arrives with Airflow (M5). |

| Column | Type | Meaning |
|---|---|---|
| `revenue_month` | date | The UTC month of the payment's `payment_date`, as the first day of the month (`2026-12-01`). |
| `policy_type` | string | The type of the paid policy: `AUTO`, `HOME`, `HEALTH`, `LIFE`, `TRAVEL`, taken from `silver.policies`. |
| `completed_payment_count` | bigint | How many payments were received in the month: `status` `COMPLETED`, or `REFUNDED` (a payment can only be refunded after it completed). |
| `gross_revenue` | decimal(18,2) | Sum of `amount` of those payments, USD: all the money received in the month. |
| `refunds` | decimal(18,2) | Sum of `amount` of the ones that were later refunded, USD. `0` when there were none. |
| `net_revenue` | decimal(18,2) | `gross_revenue − refunds`, USD: the money received in the month and kept. |

### What is and is not counted

- **Only received money.** `PENDING` and `FAILED` payments were never paid, so they are in no
  column.
- **A refund counts in the month its payment was received**, not the month it was refunded: the
  payments source records no refund time (§4.4). A refund therefore lowers `net_revenue` of the
  month the money came in, which can be a month that was already reported.
- **Payments with no known policy are left out.** A payment whose `policy_id` is not in
  `silver.policies` (an orphan, §8.3) cannot be given a `policy_type`, so it is excluded rather
  than guessed. The job prints how many it excluded (`excluded_payments`), and PAY-004 counts them
  in `platform_meta.dq_results`. A payment on a policy that was quarantined is excluded the same way.
- **Soft-deleted policies still count.** A payment's policy is looked up whatever its
  `_is_deleted`, because the money was received either way.
- **Quarantined payments are not in Silver**, so they are not in Gold either.

### How it is published

1. **DQ gate (§8.5).** For each input (`payment.payments`, `policy.policies`), the gate reads
   that entity's latest `COMMITTED` run in `platform_meta.silver_runs` and computes
   `rows_quarantined / (rows_upserted + rows_quarantined)`. If either is over **5%**
   (`--max-error-rate`), or an input has never been built, the job prints `BLOCKED`, exits
   non-zero and writes nothing.
2. **Publish.** Otherwise the whole dataset is recomputed and written with one Iceberg
   overwrite commit. A reader sees either the previous version or the new one, never a
   half-built table, and a blocked run leaves the previous version live.

The job's summary line reports the rows written, the excluded payments and each input's gate
rate.

## `gold.customer_360`

**Who is each customer, and where do they stand with us today?** (§2.1 Q1)

| | |
|---|---|
| Table | `lake.gold.customer_360`, under `s3a://gold/customer_360/` |
| Grain and key | One row per customer that exists today (not deleted, not quarantined); `customer_id` |
| Partitioning | none (one row per customer) |
| Inputs | `silver.customers`, `silver.country_region`, `silver.policies`, `silver.payments`, `silver.claims` |
| Built by | `processing/gold/customer_360.py` |

| Column | Type | Meaning |
|---|---|---|
| `customer_id` | bigint | The CRM's customer id. |
| `full_name` | string | `first_name` and `last_name`, separated by a space. |
| `email_masked` | string | The first character, `***@` and the domain (`d***@yahoo.com`). The full address stays in Silver. Null when the customer has no email. |
| `country_code` | string | ISO 3166-1 alpha-2, upper case. |
| `region` | string | The country's region from the `country_region` reference file; null if the country is not in it. |
| `active_policy_count` | bigint | Policies in force on the as-of date: status `ACTIVE` and the date between `start_date` and `end_date`. |
| `total_annual_premium` | decimal(18,2) | Annual premium of those policies: `premium_amount` × 12, 4 or 1 for monthly, quarterly or annual billing. |
| `lifetime_paid` | decimal(18,2) | Sum of the customer's `COMPLETED` payments. Refunded payments are not in it. |
| `outstanding_amount` | decimal(18,2) | Sum of `PENDING` and `FAILED` payments: billed and not paid. |
| `overdue_amount` | decimal(18,2) | The part of `outstanding_amount` whose `due_date` is before the as-of date. |
| `claim_count` | bigint | Every claim the customer filed, open or closed. |
| `total_claimed` | decimal(18,2) | Sum of their `claim_amount`. |
| `last_payment_at` | timestamp | The latest `payment_date` of a received payment (`COMPLETED` or `REFUNDED`); null if none. |
| `is_active_customer` | boolean | `active_policy_count ≥ 1`. **Q1: active customers = rows where this is true.** |

Money columns are `0`, never null, when there is nothing to sum. Payments and claims whose
customer is not in the dataset are excluded and counted (`orphan_payments`, `orphan_claims`).

## `gold.claims_analytics`

**How many claims are filed, how many are approved, and how long do they take?** (§2.1 Q3, Q4)

| | |
|---|---|
| Table | `lake.gold.claims_analytics`, under `s3a://gold/claims_analytics/` |
| Grain and key | One row per (`filed_month`, `policy_type`, `claim_type`) with at least one claim |
| Partitioning | `filed_month` |
| Inputs | `silver.claims`, `silver.policies` (for the policy type) |
| Built by | `processing/gold/claims_analytics.py` |

| Column | Type | Meaning |
|---|---|---|
| `filed_month` | date | The UTC month of `filed_at`, as its first day. |
| `policy_type` | string | The type of the claimed policy. |
| `claim_type` | string | `COLLISION`, `THEFT`, `FIRE`, … as filed. |
| `claim_count` | bigint | Claims filed. |
| `total_claimed` | decimal(18,2) | Sum of `claim_amount`. |
| `total_approved` | decimal(18,2) | Sum of `approved_amount` (null amounts count as 0). |
| `approval_rate` | decimal(10,4) | (`APPROVED` + `PAID`) ÷ (`APPROVED` + `PAID` + `REJECTED`), by current status; null when nothing is decided yet. |
| `avg_processing_days` | decimal(10,2) | Mean of `closed_at − filed_at` in days (fractional), over closed claims. **Q4.** |
| `p50_processing_days` | decimal(10,2) | Its median (exact percentile, interpolated). |
| `p90_processing_days` | decimal(10,2) | Its 90th percentile. |
| `open_claims` | bigint | Claims with no `closed_at` yet: never approved, rejected or paid. |

`closed_at` is the first `APPROVED`, `REJECTED` or `PAID` event in the claim's status history
(Silver). Claims on a policy Silver does not have are excluded and counted (`orphan_claims`).

## `gold.claim_outcomes`

**The claims behind `claims_analytics`, one row each**, so a total over several of its rows can
be computed exactly: a percentile or a rate cannot be added up from per-group figures. The Data
API's claims totals come from here (§7.6).

| | |
|---|---|
| Table | `lake.gold.claim_outcomes`, under `s3a://gold/claim_outcomes/` |
| Grain and key | One row per claim (`claim_id`) whose policy is in Silver |
| Partitioning | `filed_month` |
| Inputs | `silver.claims`, `silver.policies` (for the policy type) |
| Built by | `processing/gold/claim_outcomes.py` |

| Column | Type | Meaning |
|---|---|---|
| `claim_id` | string | The claim. No customer and no free text: this table holds no personal data. |
| `filed_month` | date | As in `claims_analytics`. |
| `policy_type` | string | As in `claims_analytics`. |
| `claim_type` | string | As in `claims_analytics`. |
| `claim_amount` | decimal(18,2) | The amount claimed. |
| `approved_amount` | decimal(18,2) | The amount approved; 0 when none. |
| `is_decided` | boolean | `APPROVED`, `PAID` or `REJECTED` now. |
| `is_approved` | boolean | `APPROVED` or `PAID` now. |
| `processing_days` | double | `closed_at − filed_at` in days, **unrounded**, so a percentile over any set of claims equals `claims_analytics`'s for the same set. Null while open. |
| `is_open` | boolean | No `closed_at` yet. |

Orphan claims are excluded and counted (`orphan_claims`), as in `claims_analytics`.

## `gold.policy_performance`

**How does each type of insurance do, month by month?**

| | |
|---|---|
| Table | `lake.gold.policy_performance`, under `s3a://gold/policy_performance/` |
| Grain and key | One row per (`month`, `policy_type`), from the first month with coverage to the as-of month, with no gaps |
| Partitioning | none |
| Inputs | `silver.policies`, `silver.claims`, `silver.claim_status_events` |
| Built by | `processing/gold/policy_performance.py` |

A policy's **coverage** runs from `start_date` to `end_date`, except: a `PENDING` policy has
none; a `LAPSED` or `CANCELLED` one ends the day before its last update (`date(updated_at) − 1`;
M4's policy events will date it exactly); and none runs past the as-of date.

| Column | Type | Meaning |
|---|---|---|
| `month` | date | The month, as its first day. |
| `policy_type` | string | The type of insurance. |
| `active_policies` | bigint | Policies covered on at least one day of the month. |
| `new_policies` | bigint | Non-pending policies whose `start_date` is in the month. |
| `lapsed_policies` | bigint | `LAPSED` policies last updated in the month. |
| `premium_written` | decimal(18,2) | Annual premium of the month's new policies. |
| `premium_earned` | decimal(18,2) | Σ annual premium × covered days in the month ÷ 365, summed exactly and rounded once. |
| `claims_paid` | decimal(18,2) | `approved_amount` of claims whose first `PAID` event is in the month. |
| `loss_ratio` | decimal(10,4) | `claims_paid ÷ premium_earned`; null when nothing was earned. |

Paid claims on a policy Silver does not have are excluded and counted (`orphan_paid_claims`).

## `gold.payment_delinquency`

**Which payments are overdue on a given day, and by how long?** (§2.1 Q5)

| | |
|---|---|
| Table | `lake.gold.payment_delinquency`, under `s3a://gold/payment_delinquency/` |
| Grain and key | One row per overdue payment per `as_of_date`; (`as_of_date`, `payment_id`) |
| Partitioning | `as_of_date`: a daily snapshot. A run replaces only its own day, so history accumulates. |
| Inputs | `silver.payments`, `silver.policies` (for the policy type) |
| Built by | `processing/gold/payment_delinquency.py` |

| Column | Type | Meaning |
|---|---|---|
| `as_of_date` | date | The day the snapshot answers for. |
| `customer_id`, `policy_id`, `payment_id` | bigint | The payment and whom it belongs to. |
| `amount` | decimal(18,2) | The amount due. |
| `days_overdue` | int | `as_of_date − due_date`, in days (1 or more). |
| `aging_bucket` | string | `1-30`, `31-60`, `61-90` or `90+` days. |
| `policy_type` | string | The type of the payment's policy, looked up in every Silver policy. Null when Silver has no such policy (the payment is still listed), and on days published before M6, when the column was added. |

A payment is overdue when its status is `PENDING` or `FAILED` and its `due_date` is before the
as-of date. A day with nothing overdue gets an empty partition, not the previous day's rows.
Query one day: `WHERE as_of_date = DATE '2026-12-14'`.

## `gold.monthly_revenue` (v1, superseded)

Use [`gold.monthly_revenue_v2`](#goldmonthly_revenue_v2). v1 stays published, unchanged, so
anything already reading it keeps working (§7.4); nothing new should read it.

Same table shape, columns and publishing as v2 (`processing/gold/monthly_revenue.py`), with one
difference: `gross_revenue` and `completed_payment_count` count only payments whose **current**
`status` is `COMPLETED`. A payment that was received and later refunded shows `REFUNDED`, so v1
leaves it out of `gross_revenue` and then subtracts it again in `refunds`. v1's `net_revenue` is
therefore too low by the month's refunds; its `gross_revenue` equals v2's `net_revenue`.

On the data loaded on 2026-12-14, v1's `net_revenue` over all months was USD 181,242.76 lower
than v2's (737 refunded payments, about 0.45% of revenue).
