# Pandas vs Spark benchmark (spec §7.5, M3)

The same workload, run by Pandas on one machine and by Spark on the standalone cluster, at
1M and 10M payments (Q7; 50M follows on a cloud VM in M7). The report, with the numbers and
where Pandas wins, is [`docs/performance/README.md`](../docs/performance/README.md); the raw
results are the JSON files in [`results/`](results/).

## Workload

The input is Silver-shaped Parquet in the lake, `s3://<platform>/benchmarks/data/<scale>/`:
`payments` (exactly N rows, in files of one million) and the `policies` they belong to. Both
engines read it from object storage, compute three results and write them back to
`benchmarks/out/<engine>/<scale>/`:

| Result | What it exercises | Definition (as in Gold, §7.4.1) |
|---|---|---|
| `revenue` | filter, join with policies, group by two keys | `monthly_revenue_v2`: received payments (COMPLETED, REFUNDED) per UTC month and policy type; count, gross, refunds, net |
| `delinquency` | filter, date arithmetic, a small group-by | `payment_delinquency` on 2026-12-11, summed per aging bucket (1-30, 31-60, 61-90, 90+) |
| `customer_payments` | a group-by with one group per customer | the payment columns of `customer_360`: lifetime paid, outstanding, overdue, last payment |

`run.py` checks that both engines produced the same rows for every result and scale.

## Running it

```bash
docker compose --profile lake --profile catalog --profile spark up -d
uv run python -m benchmarks.make_data --scale 1m     # ≈ 1.5 min
uv run python -m benchmarks.make_data --scale 10m    # ≈ 13 min
uv run python -m benchmarks.run --scales 1m 10m --repeat 3
uv run python -m benchmarks.run --scales 10m --engines spark --join merge   # the optimization's "before"
```

Stop what the benchmark does not need first (`apps`, `sources`, `query`): the Docker VM
has 6 GiB on the reference laptop.

## How it is measured

- **Same budget.** Spark: one worker with 2 cores and a 1.5 GiB executor (2.5 GiB container)
  plus a 1 GiB driver (1.5 GiB container). Pandas: one container with 2 CPUs and 4 GiB, no
  swap. Both run the `edl/spark:dev` image (Python 3.12, pandas 3.1.2, pyarrow 26.0.1).
- **Wall time** is the whole command, container start to exit, as a user waits for it;
  **work time** is from the first read to the last write, inside the job.
- **Peak memory** is the cgroup v2 `memory.peak` of fresh containers: the Pandas container;
  for Spark, the driver's container plus the worker's, which is restarted before every run
  (its idle daemon, ≈ 0.26 GiB, is included).
- Each configuration runs three times; the report gives the median and the maximum peak.
- Pandas sums money as integer cents (exact and fast); Spark keeps `decimal(12,2)`.
