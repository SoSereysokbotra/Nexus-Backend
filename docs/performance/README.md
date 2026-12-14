# Performance (spec §7.5, M3)

Three things are here:

- the **Pandas-vs-Spark benchmark** at 1M and 10M payments;
- one **optimization** with before and after numbers: broadcasting the policy lookup;
- the **physical plans** of the Gold jobs, in [`plans/`](plans/).

All figures were measured on 2026-12-14 and are reproducible with [`benchmarks/`](../../benchmarks/README.md).
Raw results: [`benchmarks/results/`](../../benchmarks/results/).

## Environment

| | |
|---|---|
| Laptop | Intel Core i5-12500H, 16 GB RAM, Windows 11 |
| Docker | Docker Desktop 29.5.2 on WSL2 (kernel 6.6.87.2); the VM has **4 CPUs and 6 GiB** |
| Running | Only `lake` (SeaweedFS, platform_meta), `catalog` (Hive Metastore) and `spark`. `apps`, `sources` and `query` were stopped. |
| Spark | 4.1.4 standalone. One worker: 2 cores and a 1.5 GiB executor, in a 2.5 GiB container. A 1 GiB driver in a 1.5 GiB container. AQE on, 8 shuffle partitions, 10 MiB broadcast threshold. |
| Pandas | pandas 3.1.2, pyarrow 26.0.1 and numpy 2.5.5, in the same `edl/spark:dev` image. One container with 2 CPUs, 4 GiB and no swap: the same budget as the Spark side. |
| Data | Generator seed 20261211, default profile with no defects, as of 2026-12-11. Silver-shaped Parquet in the lake (`s3://platform/benchmarks/data/`). |

| Scale | Payments | Policies | Customers | Parquet on S3 |
|---|---|---|---|---|
| 1M | 1,000,000 | 147,903 | 63,116 | payments 16 MiB, policies 3.7 MiB |
| 10M | 10,000,000 | 1,480,082 | 633,698 | payments 161 MiB in 10 files, policies 31 MiB |

The workload has three results, taken from the Gold definitions:

- **revenue:** `monthly_revenue_v2`, a filter plus a join with policies plus a group-by;
- **delinquency:** the aging buckets of `payment_delinquency`;
- **customer_payments:** the payment columns of `customer_360`, a group-by with one group per customer.

Both engines read the inputs from object storage and write their results back. For every scale, `run.py` checked that both engines produced the same rows.

## Pandas vs Spark

Each figure is the median of 3 runs; peak memory is the maximum of the 3 runs.

- **Wall time** is the whole command, from container start to exit.
- **Work time** is from the first read to the last write.
- **Peak memory** is the cgroup `memory.peak` of fresh containers. For Spark it is the driver's container plus the worker's, and the worker's includes its idle daemon (≈ 0.26 GiB).

| Scale | Engine | Wall | Work | read | revenue | delinquency | customer_payments | Peak memory |
|---|---|---|---|---|---|---|---|---|
| 1M | **Pandas** | **4.6 s** | **1.1 s** | 0.3 s | 0.6 s | 0.04 s | 0.2 s | **0.37 GiB** |
| 1M | Spark | 38.2 s | 19.3 s | 6.0 s | 7.7 s | 1.6 s | 2.9 s | 1.81 GiB (driver 0.66, worker 1.15) |
| 10M | **Pandas** | **14.8 s** | **10.9 s** | 3.3 s | 6.2 s | 0.1 s | 1.0 s | **2.00 GiB** |
| 10M | Spark | 65.4 s | 47.4 s | 6.2 s | 26.3 s | 3.2 s | 9.4 s | 2.98 GiB (driver 0.68, worker 2.31) |

Spark's work time also includes about 7 s of session start-up before it, and its wall time includes the `docker compose run` and JVM start.

### Where Pandas wins, and why

**At both scales, on this budget, Pandas wins on every measure:**

- **Wall time:** 8× faster at 1M and 4.4× faster at 10M.
- **Work time:** 18× faster at 1M and 4.3× faster at 10M.
- **Peak memory:** 1.5 to 5× less.

This is the expected result for data that fits in one process's memory:

- **Fixed costs dominate Spark at small sizes.** About 18 s of each Spark run happens before or around the work: the container, the JVM, a session of about 7 s, executors registering with the master, and about 6 s to list and read the Parquet footers over S3A. Pandas starts in about 3 s and reads 1M rows in 0.3 s.
- **On 2 cores there is little to parallelize.** Pandas and Arrow run vectorized C loops over columns in one process. Spark splits the same work into tasks and shuffles rows between them, serializing them to disk and back. Its parallelism only pays when there are more cores or more data than one machine holds.
- **The JVM costs memory up front.** Spark's peak at 1M (1.8 GiB) is close to its configured heap, whatever the data; Pandas holds only the columns it read (0.37 GiB).

**Where it turns: memory.** Pandas' time and memory grow in step with the data. From 1M to 10M, work went ×10 (1.1 → 10.9 s) and memory ×5.4 (0.37 → 2.0 GiB). Spark's work went only ×2.5 (19.3 → 47.4 s), because its fixed costs are spread over more rows, and its memory is capped by configuration: it spills to disk instead of growing.

Extrapolating linearly, which is an estimate and not a measurement, 50M payments would need about 10 GiB in Pandas. That is more than its 4 GiB budget and more than this laptop's whole 6 GiB VM, so Pandas would fail with an out-of-memory error. Spark would run the same job in the same 4 GiB, more slowly. That is why the 50M run happens on a cloud VM in M7 (Q7), where Spark gets the cores that make its parallelism worth having.

**Rule for this project:** single-machine data such as a Gold-sized extract, an analysis or a test fixture → Pandas. Lake-scale tables, anything that must keep working as volume grows, and anything that writes Iceberg → Spark.

## Optimization: broadcast the policy lookup

The **revenue** result joins received payments with the `policy_id → policy_type` lookup. It was Spark's slowest step at 10M, at 26.3 s.

**Before** ([plan](plans/benchmark-revenue-10m-sort-merge.txt)). Spark planned a **SortMergeJoin**:

- Spark estimates the policies table from its file size, 31 MiB, which is over the 10 MiB broadcast threshold.
- At run time, the shuffled policy side measured 45.2 MiB, still over the threshold, so AQE did not switch to a broadcast.
- Both sides were therefore shuffled and sorted, including **9.77M received payments (522 MiB of shuffle data)**.

At 1M the policies file is 3.7 MiB, and Spark broadcast it on its own.

**After** ([plan](plans/benchmark-revenue-10m-broadcast.txt)). A broadcast hint on the two-column lookup (`benchmarks/spark_job.py --join broadcast`) gives a **BroadcastHashJoin**:

- the lookup's 1.48M rows are sent once to the executor;
- the payments are joined where they were read, and are not shuffled for the join.

| Spark at 10M, 3 runs each | Before (sort-merge) | After (broadcast) | Change |
|---|---|---|---|
| revenue step | 26.3 s | 16.0 s | **−39%** |
| work time | 47.4 s | 34.4 s | −27% |
| wall time | 65.4 s | 51.2 s | −22% |
| peak memory, worker | 2.31 GiB | 1.51 GiB | −35% |
| peak memory, driver | 0.68 GiB | 0.89 GiB | +31% (the driver collects and builds the broadcast) |
| peak memory, total | 2.98 GiB | 2.39 GiB | −20% |

The other two results do not use the join, but they also got faster in these runs (delinquency 3.2 → 2.4 s, customer_payments 9.4 → 7.8 s). The likely reason is less memory pressure on the executor. That is not the subject of this experiment.

**Where it applies:**

- **The broadcast side must stay small.** A broadcast costs driver memory and network once per executor. A two-column lookup of 1.5M rows is about 45 MiB; at 50M payments the policies grow to about 7.4M rows, which needs a test before keeping the hint.
- **The hint goes on the lookup, never on the fact table.**
- **The Gold jobs do not need it today.** Their Silver inputs are well under the threshold, and their final plans already broadcast every lookup (below). The hint is for lake-scale tables, and the M7 run at 50M is where to confirm it.

To reproduce:

```bash
uv run python -m benchmarks.run --scales 10m --engines spark --join auto       # before (the default)
uv run python -m benchmarks.run --scales 10m --engines spark --join broadcast  # after
```

## Gold job plans

`processing/gold/explain.py` prints each dataset's formatted plan before execution and its final adaptive plan after. They were captured on the 2026-12-11 seed (10,000 customers, 157,652 payments), on the cluster, and are in [`plans/`](plans/).

| Dataset | What the final plan shows |
|---|---|
| `monthly_revenue_v2` | One BroadcastHashJoin (payments × policy type), one hash aggregate; AQE coalesced the shuffle. |
| `monthly_revenue` (v1) | A **FullOuter SortMergeJoin** between the gross and refund aggregates. A full outer join cannot broadcast, so both sides are shuffled. v2 computes both in one aggregate and has no such join. |
| `customer_360` | Four lookups and aggregates joined to customers, all BroadcastHashJoins. Payments and claims are aggregated per customer **before** the join, so only one row per customer reaches it. |
| `claims_analytics` | One BroadcastHashJoin. `percentile` needs an ObjectHashAggregate, which keeps every group's values in memory; that is fine at this size, but `percentile_approx` is the fallback if one group grows large. |
| `policy_performance` | Initially a SortMergeJoin and two BroadcastNestedLoopJoins: the month grid × policy types, and policies × months on a date-range condition. AQE turned the sort-merge into a broadcast at run time. The nested loops are deliberate: the grid has about 37 months, so policies × months is at most 37× the policies. |
| `payment_delinquency` | A scan and a projection: no join, no shuffle. |

**Not done, and why:**

- **Skew handling (AQE skew join).** Not needed: the generator's customers have a handful of policies each, and no join key is skewed.
- **Partition pruning.** Not needed for these jobs: every Gold job reads its whole input. `payment_delinquency` filters on `due_date < as_of`, which keeps almost every `months(due_date)` partition.
- **Iceberg's `S3FileIO` (§15.4.2).** Not evaluated yet: listing and reading footers over S3A takes about 6 s per job, and is the next thing to measure.
