# Runbook F9: object storage near capacity

**Scenario:** the disk under the object store (SeaweedFS, the `seaweedfs-data` volume) fills up:
Bronze grows every hour, Iceberg keeps old snapshots, and nothing has been cleaned up.
**Expected behaviour (spec §10.2 F9, §12.2):** `StorageHigh` warns at 80%. When less than 5% of
the disk is free, SeaweedFS marks every volume read-only (`-volume.minFreeSpace=5`) and refuses
all writes. It checks free space on a timer, so a fast burst of writes can pass 95% before the
check runs; on a real disk the 5% reserve is large, so normal pipeline writes cannot. A bucket can
also be refused earlier, when SeaweedFS cannot give it a new volume. A pipeline that writes then
fails without committing: its batch is FAILED, the watermark does not move, and nothing
half-written becomes visible. Everything already stored stays readable.

## Detect

- `StorageHigh` (warning): `edl:object_storage_used_ratio > 0.8` for 5 minutes. The ratio is
  `used / all` of SeaweedFS's data disk, from `SeaweedFS_volumeServer_resource` (port 9324 inside
  the Docker network, scraped by Prometheus). SeaweedFS refreshes it about once a minute.
- When writes have stopped: extraction tasks fail, with `InternalError` from the S3 `PutObject`
  call in the batch error, and SeaweedFS's log says `No writable volumes`:

  ```bash
  docker compose logs seaweedfs --since 10m | grep -i "writable"
  ```

- The disk as SeaweedFS sees it:

  ```bash
  docker compose exec -T seaweedfs df -h /data
  ```

## Recover

1. Do not delete Bronze or Iceberg data files by hand, and do not move watermarks. A batch that
   failed has written nothing that a reader can see; the next good run reads its window again.
2. Free space with the normal maintenance, which deletes only what retention allows:
   - expire old Iceberg snapshots and remove orphan files (`lake_maintenance` DAG, or the
     maintenance job by hand);
   - shorten a retention if the data is allowed to go (spec §6.1: retention is enforced by platform
     jobs, not bucket lifecycle rules).
3. Deleting objects does not free the disk at once: SeaweedFS marks them deleted and reclaims the
   space when it vacuums (by itself every 14 minutes, for volumes with more than 30% garbage).
   To reclaim it now:

   ```bash
   printf 'lock\nvolume.vacuum -garbageThreshold 0.1\nunlock\n' | docker compose exec -T seaweedfs weed shell
   ```

4. If retention cannot free enough, the disk is too small: give Docker's disk more room. In
   production terms, add capacity or move to a larger backend (`rb-storage-backend-switch.md`).
5. Rerun the failed tasks (or wait for the next scheduled run).

## Verify

- `df` shows the disk well under 80%, and `StorageHigh` has cleared.
- The rerun of each failed extraction is COMMITTED, and its `window_start` is the failed batch's.
- Silver and Gold builds after it are COMMITTED and PUBLISHED.

## Chaos test result (M6, 2026-12-22)

Run in the disposable `edl-chaos` Compose project only (`tests/chaos/test_m6_group4_storage.py`,
marker `chaos`). SeaweedFS kept its data on a 256 MiB tmpfs (`infrastructure/compose/chaos-storage.yml`),
so the test filled a small, bounded disk and never the Docker disk. That file uses 4 MiB volumes
and room for 100 of them, so disk space, not the number of volumes, runs out, as on a real disk.
The stack was SeaweedFS, `platform_meta`, `crm_db` with `customer-service`, and monitoring; the
extractor ran on the host. Filler objects (1 MiB each) were written with the storage admin
identity, to their own bucket and then under `_chaos_fill/` in the Bronze bucket.

`COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_group4_storage.py`

| Step | Result |
|---|---|
| Customers registered through the API, then extracted | `COMMITTED`, 25 rows: the batch to read back later |
| Disk filled to 82% (209 filler objects) | `StorageHigh` pending at 10:39:24 UTC, firing 5 minutes later (`instance=seaweedfs:9324`) |
| 5 more customers, extraction at 82% | `COMMITTED`: ingestion still works between 80% and 95% |
| Filler written until refused | The filler bucket was refused at **99.7%** of the disk (45 more objects); a write to Bronze was then refused too. SeaweedFS marked 81 volumes read-only (`isDiskSpaceLow`) |
| 5 more customers (`31`–`35`), extraction on the full disk | Exit code 1, `FAILED`: `ClientError: InternalError` from `PutObject` after botocore's 3 attempts. The watermark stayed at 10:44:44 |
| The first batch read back | Same 25 rows: stored data stays readable |
| Recovery: 254 filler objects deleted, then `volume.vacuum` | Disk from 99.7% to 0.4% |
| Bronze writable again | 45 s after the vacuum (SeaweedFS lifts its read-only mark on its next check) |
| Extraction | `COMMITTED`, 10 rows, window start 10:39:44, the same as the failed batch's: customers `31`–`35` included |
| Alert | `StorageHigh` cleared |
| Memory | `edl-chaos` 0.81 GiB (limit 5.5 GiB) |

**Finding:** SeaweedFS does not stop writes at exactly 95%. It checks free space on a timer, and
the test's burst (1 MiB about every 0.3 s on a 256 MiB disk) reached 99.7% before the check
made every volume read-only. On the real disk the 5% reserve is tens of gigabytes, which the
pipelines' write rate cannot use up between two checks, but the guard is "about 95%", not a hard
line. `StorageHigh` at 80% is the warning to act on.

**Also found while building the test:** SeaweedFS gives every bucket volumes of its own and sizes
the volume count from the free disk. On a small disk with large volumes, a bucket can be refused
while the disk still has room (the first try, with 16 MiB volumes, refused the filler before the
disk reached 82%).
The real setup (1 GiB volumes on a large disk) is far from that limit.

Evidence: `docs/runbooks/evidence/m6-group4/f9-storage-near-capacity.json` and
`storage-high-alert.txt`. Result: **PASSED**.
