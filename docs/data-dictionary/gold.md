# Gold datasets

Gold holds the business metrics, built from Silver and joined across source systems (§7.4).
Each dataset's definition is the contract with the business (§2.1): a change to what a column
means is a new dataset version (`gold.<name>_v2` next to v1), not an edit in place.

## `gold.monthly_revenue`

**How much money did the company receive each month, by type of insurance?** (§2.1 Q2)

| | |
|---|---|
| Table | `lake.gold.monthly_revenue`, stored under `s3a://gold/monthly_revenue/` |
| Dataset version | v1 |
| Owner | Data Engineering |
| Grain | One row per (`revenue_month`, `policy_type`) that had a completed or refunded payment |
| Key | `revenue_month`, `policy_type` |
| Partitioning | none (one row per month and type, a few hundred rows) |
| Inputs | `silver.payments`, `silver.policies` |
| Built by | `processing/gold/build.py --dataset monthly_revenue`; the definition is in `processing/gold/monthly_revenue.py` |
| Refresh | On demand for now: every run recomputes all months. Daily scheduling arrives with Airflow (M5). |

| Column | Type | Meaning |
|---|---|---|
| `revenue_month` | date | The UTC month of the payment's `payment_date`, as the first day of the month (`2026-12-01`). |
| `policy_type` | string | The type of the paid policy: `AUTO`, `HOME`, `HEALTH`, `LIFE`, `TRAVEL`, taken from `silver.policies`. |
| `completed_payment_count` | bigint | How many payments with `status = 'COMPLETED'` were paid in the month. `0` when the month had refunds only. |
| `gross_revenue` | decimal(18,2) | Sum of `amount` of those `COMPLETED` payments, USD. |
| `refunds` | decimal(18,2) | Sum of `amount` of payments with `status = 'REFUNDED'` whose `payment_date` is in the month, USD. `0` when there were none. |
| `net_revenue` | decimal(18,2) | `gross_revenue − refunds`, USD. **Read the known issue below before using it.** |

### What is and is not counted

- **Only paid money.** `PENDING` and `FAILED` payments are not revenue and are not in any column.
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

### Known issue: refunds are subtracted twice

Silver holds each payment's **current** status. A payment that was completed and later refunded
shows `status = 'REFUNDED'`, so it is **already missing** from `gross_revenue`. `refunds` then
subtracts it a second time, so `net_revenue` is too low by the month's refunds. In the data
loaded on 2026-12-14 that was 739 refunded payments, about USD 181,000 over all months (about
0.45% of gross revenue).

`gross_revenue` on its own is the money received and kept. The definition in §2.1 Q2 ("completed
payments … minus refunds in the same month") was written for a stream of payment events and
needs a decision before it changes; any fix is a v2 of this dataset. Until then, use
`gross_revenue` for money received net of refunds, and `refunds` for the money that went back.

### Not built yet

The spec (§7.4) wants closed months frozen after reconciliation, so a late correction does not
change a month that was already reported. Today every run recomputes every month.
