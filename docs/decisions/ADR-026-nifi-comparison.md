# ADR-026: Keep Python for batch ingestion; NiFi stays a proof of concept

| | |
|---|---|
| **Status** | Accepted (2026-12-17) |
| **Date** | 2026-12-16 |
| **Decided by** | Project owner (M5 review), from the observations of the M5 proof of concept |
| **Related** | ADR-005 (one ingestion path per source), ADR-006 (deterministic batches), ADR-021 (Claims API) |
| **Spec references** | §5.1, §5.4 of the [technical specification](../architecture/technical-specification.md) |

## Context

§5.4 asks for claims ingestion to be built a second time in Apache NiFi and compared with the Python
extractor. The flow reads MongoDB (`GetMongo`), names each file by its content hash
(`CryptographicHashContent`) and writes JSON to `bronze_poc/nifi/claims/` (`PutS3Object`). It is deployed
as code by [claims_poc.py](../../ingestion/nifi/claims_poc.py) and isolated: nothing reads its output, and
it moves no watermark.

## Decision

1. The Python extractors remain the only batch ingestion path.
2. The NiFi flow stays in the repository as a proof of concept, outside the normal stack.
3. Reconsider NiFi if the platform has to take in many simple feeds (files, SFTP, vendor APIs) that
   people other than developers must change.

## Comparison, as measured on 2026-12-16

All 1,967 claims, one window, 7 rounds, NiFi 2.13.0 on the reference laptop. The documents were identical
on both sides: none missing, extra, duplicated or different.

| | NiFi | Python |
|---|---|---|
| **Throughput** (median) | 0.38 s | 0.84 s from MongoDB; 1.38 s through the Claims API |
| **What that includes** | Plain JSON, 2.2 MB | Typed Parquet, 0.4 MB, with record ids and a staged publish |
| **Memory** | 946 MiB, running all the time | None between runs |
| **Ease of change** | Quick to rearrange on screen; keeping the flow as reviewed code took more code than the reader it replaces | A normal code change |
| **MongoDB down** | Error after 30 s, shown **only** as a bulletin: no failed file, and the flow looks finished | Exception after 5.5 s, then retries, then a failed task |
| **Storage down** | 12 s outage: recovered by itself. Longer: 4 files kept in a visible queue | Retries, then the batch is marked `FAILED` and the watermark stays |
| **Observability** | Very good inside NiFi (queues, counts, bulletins), separate from Airflow and `batch_runs` | `batch_runs`, Airflow and the logs |
| **Testability** | Needs a running NiFi; only the helper code has unit tests | Unit and integration tests in CI |

The timings show that NiFi is not slower for this source. They do not show that it is faster at the same
work, because the Python side does more. The volume is small; nothing here was measured at scale.

## Consequences

**Positive**
- One set of rules for windows, batch ids, contracts and metadata. `GetMongo` keeps no watermark, so NiFi
  would need all of these built again.
- About 1 GiB stays free on a 6 GiB machine.

**Negative / risks**
- No visual view of the ingestion flows, and no ready-made connectors for new kinds of source.

## Verification

- `python -m ingestion.nifi.claims_poc compare --rounds 7` reported identical content for the window
  1970-01-01 to 2026-12-16T16:00Z. Every rerun of that window wrote the same 4 objects.
- The first version of the flow failed to log in to MongoDB and still looked finished. The script now
  treats NiFi's error bulletins as a failed run. The cause: NiFi's user and password settings always log in
  against the `admin` database, while the read-only user belongs to `claims_db`.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| Move all batch ingestion to NiFi | Windows, deterministic batches, contract checks and `batch_runs` would have to be rebuilt, for about 1 GiB of constant memory |
| Use NiFi for claims only | Two ingestion systems to operate, and it bypasses the Claims API (ADR-021) |
| Delete the proof of concept | It documents the comparison and can be run again |
