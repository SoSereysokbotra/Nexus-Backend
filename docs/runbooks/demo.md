# Demo: a live CDC event from Postgres to Gold, and a recovery (M6)

**For:** an interviewer or reviewer who wants to see the platform work end to end (spec §2.2).
**Shows:** one payment, paid through the Payment service, travelling Postgres → Debezium →
Kafka → Spark → Silver → Gold. Then the stream crashes, a second payment is made while it is
down, and the stream recovers with no lost and no duplicated event (F4).
**Takes:** about 3–4 minutes of machine time (two rehearsals: 3.9 and 3.1 min), so with
explanations it fits in 10 minutes. Preparing the lake takes about 8 minutes and is done before
the audience arrives.

Everything runs in its own Compose project, `edl-demo`, from empty volumes. The everyday `edl`
project is not touched. The demo needs about 4 GiB in the Docker VM: 3.9 GiB when ready, and a
watch set at 5.2 GiB never fired during the Gold builds of the first rehearsal.

## Before the audience: prepare (about 8 minutes)

```bash
uv run scripts/demo.py prepare
# when another program holds port 9000 (the object store's host port):
uv run scripts/demo.py prepare --s3-port 19000
```

It refuses to start if `edl-demo` already has containers or a host port it needs is taken. It
then:

1. seeds the four source systems (`seed --size small`: 10,000 customers, 157,377 payments) and
   extracts them to Bronze;
2. builds Silver and every Gold dataset;
3. cuts `silver.payments` over from batch to CDC (spec §3.3), starts Kafka, Kafka Connect with
   Debezium, the `stream-payments-cdc` Spark job and Trino;
4. waits until Debezium's snapshot of all 157,377 payments has reached Silver (about 1.5 min).

It ends with `ready: start the demo with ...`. The last lines of a good run:

```
[07:27]   157,377 of 157,377 payments carry a CDC version
[07:55] memory ready: 3.93 GiB in edl-demo (stop above 5.5 GiB)
```

## The demo

```bash
uv run scripts/demo.py run --pause     # same --s3-port as prepare, if you used one
```

`--pause` waits for Enter before each act, so you can talk. Without it the acts run straight
through. The script checks every claim it prints and stops with `FAILED: <reason>` if one is
not true.

| Act | What happens | What to point at | Rehearsal |
|---|---|---|---|
| 1. A payment not paid yet | Picks a `PENDING` payment whose policy is in Silver | The same row in Postgres, in `silver.payments` and its month in `gold.monthly_revenue_v2` | – |
| 2. The customer pays | `POST /v1/payments/{id}/complete` on the Payment service | `200`, and Postgres now says `COMPLETED` with a `payment_date` | – |
| 3. CDC carries it to Silver | Debezium reads the WAL, Kafka holds the event, Spark merges it every 15 s | Silver says `COMPLETED`. Bronze `payments_cdc` holds two events for the id: `r` (the snapshot) and `u` (this update), each with its WAL position (LSN) and Kafka offset | 39 s, 30 s |
| 4. Gold publishes it | The Gold build recomputes this month | `Change: +1 payment, +<amount>`: exactly the payment, to the cent | build 35 s, 42 s |
| 5. The stream crashes (F4) | `docker kill` the stream; a second payment is completed | The end offset of one Kafka partition moves by 1; Silver still says `PENDING` 20 s later. Nothing is lost: the event waits in Kafka | – |
| 6. Recovery | `docker restart` the stream, as [rb-streaming-restart.md](rb-streaming-restart.md) says | Silver says `COMPLETED`; exactly 1 Silver row and 1 update event in Bronze: the stream resumed from its checkpoint, with no duplicate | 63 s, 45 s after the restart |
| 7. Gold again | The Gold build runs again | `Change: +1 payment, +<amount>` for the second payment | build 62 s, 36 s |

Points worth saying while it runs:

- **Act 3.** Ordering comes from the LSN, not from arrival time, so a duplicate or late event
  cannot overwrite a newer one (spec §5.2).
- **Act 4.** Gold reads only Silver. The DQ gate checks the inputs before every publish (§8.5).
- **Acts 5–6.** On the real platform the `streaming_healthcheck` DAG does this restart on its
  own, and `StreamingStalled` alerts if the stream stays behind (F4, §10.2). The demo does it by
  hand so it fits in the time.

The demo can be run again on the same prepared lake: each run picks new payments. It was run
twice in a row.

## If something goes wrong

- `FAILED: the stream or the connector is not running`: run `prepare` again, after `down`.
- `FAILED: ... timed out`: look at the stream's log,
  `docker compose -p edl-demo --profile streaming-jobs logs --tail 50 stream-payments-cdc`.
  After a kill, the first micro-batch can take up to about 60 s (Spark starts again).
- `FAILED: edl-demo uses ... GiB`: the Docker VM is too full. Stop other projects, then `down`
  and `prepare` again.

## Afterwards

```bash
uv run scripts/demo.py down      # removes edl-demo and its volumes
```

## Rehearsal (2026-12-22)

On the reference laptop (Docker VM 5.8 GiB), from empty volumes. Output in
[evidence/m6-demo/](evidence/m6-demo/).

| | Run 1 | Run 2 |
|---|---|---|
| Postgres → Silver | 39.3 s | 29.7 s |
| Postgres → Gold (Silver, then the Gold build) | 75.1 s | 73.0 s |
| Stream down | 27 s | 27 s |
| Restart → Silver | 62.6 s | 45.1 s |
| Whole demo | 3.9 min | 3.1 min |
| Memory at the end | 3.47 GiB | 3.46 GiB |
| Gold moved by | +1 payment, +1,239.81 (HEALTH); +1, +53.03 (HOME) | +1, +24.26; +1, +333.00 (both HOME) |
| Duplicates after the restart | none (1 Silver row, 1 update event) | none |

`prepare` took 7 min 55 s (images already built).
