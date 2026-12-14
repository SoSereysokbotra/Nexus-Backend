# Gold datasets

Gold holds the business metrics, built from Silver and joined across source systems (§7.4).
Each dataset's definition is the contract with the business (§2.1): a change to what a column
means is a new dataset version (`gold.<name>_v2` next to v1), not an edit in place.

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
| Refresh | On demand for now: every run recomputes all months. Daily scheduling arrives with Airflow (M5). |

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
2. **Publish.** Otherwise the whole dataset is recomputed and written with one
   `INSERT OVERWRITE`, a single Iceberg commit. A reader sees either the previous version or the
   new one, never a half-built table, and a blocked run leaves the previous version live.

The job's summary line reports the rows written, the excluded payments and each input's gate
rate.

### Not built yet

The spec (§7.4) wants closed months frozen after reconciliation, so a late correction does not
change a month that was already reported. Today every run recomputes every month.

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
