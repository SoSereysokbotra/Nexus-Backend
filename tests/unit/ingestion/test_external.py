"""External file ingestion: landing zone -> Bronze (spec §5.5)."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from memory_store import MemoryObjectStore

from ingestion import bronze, contracts
from ingestion.external import ExternalFileIngestor, FileRejected, batch_id_for, checksum_of, parse_file
from ingestion.metadata.store import BatchRun, BatchSpec, BatchStart

INGESTED_AT = datetime(2026, 12, 13, 9, 15, 0, tzinfo=UTC)
GOOD = (
    b"country_code,country_name,region,sub_region\n"
    b"US,United States,Americas,Northern America\n"
    b"DE,Germany,Europe,Western Europe\n"
)


@pytest.fixture
def contract():
    return contracts.load("external.country_region")


class FakeMetadata:
    """The bits of MetadataStore the job uses, with no database."""

    def __init__(self) -> None:
        self.runs: dict[str, BatchRun] = {}
        self.commits: list[tuple[BatchSpec, int, tuple[str, ...], bool]] = []
        self.failures: list[str] = []

    def batch(self, batch_id: str) -> BatchRun | None:
        return self.runs.get(batch_id)

    def start(self, spec: BatchSpec, *, contract_version: int | None = None) -> BatchStart:
        previous = self.runs.get(spec.batch_id)
        attempt = previous.attempt + 1 if previous else 1
        ingested_at = previous.ingested_at if previous else INGESTED_AT
        self.runs[spec.batch_id] = BatchRun(
            batch_id=spec.batch_id,
            status="RUNNING",
            attempt=attempt,
            row_count=None,
            files=None,
            finished_at=None,
            ingested_at=ingested_at,
        )
        return BatchStart(attempt=attempt, ingested_at=ingested_at)

    def commit(
        self, spec: BatchSpec, *, row_count: int, files: list[str], bytes_written: int = 0, advance: bool = True
    ) -> None:
        self.commits.append((spec, row_count, tuple(files), advance))
        self.runs[spec.batch_id] = replace(
            self.runs[spec.batch_id], status="COMMITTED", row_count=row_count, files=list(files)
        )

    def fail(self, spec: BatchSpec, error: str) -> None:
        self.failures.append(error)


@pytest.fixture
def ingestor() -> ExternalFileIngestor:
    landing, bronze_store = MemoryObjectStore("landing"), MemoryObjectStore("bronze")
    return ExternalFileIngestor(landing, bronze_store, FakeMetadata(), now=INGESTED_AT)


# ---------------------------------------------------------------- validation


def test_a_valid_file_parses_into_typed_rows(contract):
    rows = parse_file(contract, "country_region_1.csv", GOOD)
    assert rows[0] == {
        "country_code": "US",
        "country_name": "United States",
        "region": "Americas",
        "sub_region": "Northern America",
    }
    assert len(rows) == 2


@pytest.mark.parametrize(
    ("name", "data", "code"),
    [
        ("country_region.json", GOOD, "unsupported_format"),
        ("empty.csv", b"country_code,country_name,region,sub_region\n", "empty_file"),
        ("short.csv", b"country_code,country_name,region\nUS,United States,Americas\n", "header_mismatch"),
        (
            "extra.csv",
            b"country_code,country_name,region,sub_region,note\nUS,United States,Americas,,\n",
            "header_mismatch",
        ),
        (
            "missing.csv",
            b"country_code,country_name,region,sub_region\n,United States,Americas,\n",
            "missing_value",
        ),
        (
            "dup.csv",
            b"country_code,country_name,region,sub_region\nUS,United States,Americas,\nUS,United States,Americas,\n",
            "duplicate_key",
        ),
        ("latin1.csv", b"country_code\nUS\xff\n", "encoding"),
    ],
)
def test_a_bad_file_names_its_problem(contract, name, data, code):
    with pytest.raises(FileRejected) as raised:
        parse_file(contract, name, data)
    assert raised.value.code == code


# ---------------------------------------------------------------- the job


def upload(ingestor: ExternalFileIngestor, name: str, data: bytes) -> None:
    ingestor.landing.objects[f"external/country_region/{name}"] = data


def test_a_valid_file_lands_in_bronze_and_moves_to_the_archive(ingestor, contract):
    upload(ingestor, "country_region_1.csv", GOOD)
    reports = ingestor.run(contract)

    assert len(reports) == 1
    report = reports[0]
    assert report.outcome == "ingested"
    assert report.rows == 2
    assert report.destination == "_archive/country_region/country_region_1.csv"

    checksum = checksum_of(GOOD)
    expected_key = (
        f"external/country_region/ingest_date=2026-12-13/batch_id={batch_id_for(checksum)}/part-00000.parquet"
    )
    assert report.batch_id == batch_id_for(checksum)
    table = pq.read_table(pa.BufferReader(ingestor.bronze.objects[expected_key]))
    assert table.num_rows == 2
    names = set(table.column_names)
    assert {"_record_id", "_source_system", "_source_entity", "_batch_id", "_ingested_at", "_source_version"} <= names
    assert {"_source_file", "_file_checksum"} <= names
    row = table.to_pylist()[0]
    assert row["_source_file"] == "country_region_1.csv"
    assert row["_file_checksum"] == checksum

    # The original is archived, not deleted, and the landing folder is empty.
    assert "external/country_region/country_region_1.csv" not in ingestor.landing.objects
    assert ingestor.landing.objects["_archive/country_region/country_region_1.csv"] == GOOD
    # A file batch must not move a watermark.
    spec, rows, files, advance = ingestor.metadata.commits[0]
    assert rows == 2 and files == (expected_key,) and advance is False
    assert spec.window_end > spec.window_start


def test_redelivering_the_same_content_ingests_it_once(ingestor, contract):
    upload(ingestor, "country_region_1.csv", GOOD)
    ingestor.run(contract)
    upload(ingestor, "country_region_1_copy.csv", GOOD)
    reports = ingestor.run(contract)

    assert [r.outcome for r in reports] == ["duplicate"]
    assert reports[0].destination == "_archive/country_region/country_region_1_copy.csv"
    # One Parquet object, one COMMITTED batch, one archive entry per delivery.
    assert len([key for key in ingestor.bronze.objects if "part-" in key]) == 1
    assert len(ingestor.metadata.commits) == 1


def test_an_invalid_file_is_rejected_with_a_reason_and_never_loaded(ingestor, contract):
    bad = b"country_code,country_name,region\nUS,United States,Americas\n"
    upload(ingestor, "broken.csv", bad)
    reports = ingestor.run(contract)

    report = reports[0]
    assert report.outcome == "rejected"
    assert report.reason is not None and report.reason["code"] == "header_mismatch"
    assert report.destination == "_rejected/country_region/broken.csv"
    assert ingestor.bronze.objects == {}
    assert ingestor.metadata.commits == []
    sidecar = json.loads(ingestor.landing.objects["_rejected/country_region/broken.csv.reason.json"])
    assert sidecar["code"] == "header_mismatch"
    assert sidecar["checksum"] == checksum_of(bad)
    assert sidecar["dataset"] == "external.country_region"
    assert ingestor.landing.objects["_rejected/country_region/broken.csv"] == bad


def test_a_failed_copy_leaves_a_failed_batch_and_no_archive_move(ingestor, contract):
    upload(ingestor, "country_region_1.csv", GOOD)
    ingestor.bronze.fail_on_copy = "part-00000.parquet"

    with pytest.raises(ConnectionError):
        ingestor.run(contract)

    assert ingestor.metadata.failures
    assert ingestor.metadata.commits == []
    assert "external/country_region/country_region_1.csv" in ingestor.landing.objects


def test_a_non_file_contract_is_refused(ingestor):
    with pytest.raises(contracts.ContractError, match="not a file contract"):
        ingestor.run(contracts.load("crm.customers"))


def test_the_file_contract_has_no_watermark(contract):
    assert contract.is_file
    assert contract.kind == "file"
    assert contract.watermark == ""
    assert not contract.watermarked
    assert contract.primary_key == ("country_code",)
    assert bronze.file_bronze_schema(contract).names[-2:] == ["_source_file", "_file_checksum"]


def _typed_contract() -> contracts.Contract:
    return contracts.Contract(
        name="external.typed",
        version=1,
        source_system="external",
        source_entity="typed",
        primary_key=("id",),
        watermark="",
        columns=(
            contracts.Column("id", "integer", False),
            contracts.Column("big_id", "bigint", False),
            contracts.Column("amount", "decimal", False, precision=6, scale=2),
            contracts.Column("eff_date", "date", False),
            contracts.Column("recorded_at", "timestamp", False),
            contracts.Column("meta", "json", True),
        ),
        kind="file",
    )


def test_duplicate_csv_header_is_rejected(contract):
    with pytest.raises(FileRejected) as raised:
        parse_file(
            contract,
            "dup_header.csv",
            b"country_code,country_name,region,sub_region,country_code\nUS,United States,Americas,,DE\n",
        )
    assert raised.value.code == "header_mismatch"


def test_typed_file_columns_ingest_and_reject_invalid_values(ingestor):
    typed = _typed_contract()
    good = (
        b"id,big_id,amount,eff_date,recorded_at,meta\n"
        b'1,9000000000,123.45,2026-12-13,2026-12-13T09:15:00Z,"{""ok"":true}"\n'
    )
    ingestor.landing.objects["external/typed/good.csv"] = good
    reports = ingestor.run(typed)
    assert reports[0].outcome == "ingested"
    key = next(k for k in ingestor.bronze.objects if k.endswith(".parquet"))
    row = pq.read_table(pa.BufferReader(ingestor.bronze.objects[key])).to_pylist()[0]
    assert row["id"] == 1
    assert row["big_id"] == 9000000000
    assert str(row["eff_date"]) == "2026-12-13"

    bad_payloads = [
        ("bad_date.csv", b"id,big_id,amount,eff_date,recorded_at,meta\n1,1,1.00,not-a-date,2026-12-13T00:00:00Z,\n"),
        ("bad_ts.csv", b"id,big_id,amount,eff_date,recorded_at,meta\n1,1,1.00,2026-12-13,not-a-ts,\n"),
        (
            "overflow_int.csv",
            b"id,big_id,amount,eff_date,recorded_at,meta\n9999999999,1,1.00,2026-12-13,2026-12-13T00:00:00Z,\n",
        ),
        ("bad_scale.csv", b"id,big_id,amount,eff_date,recorded_at,meta\n1,1,1.234,2026-12-13,2026-12-13T00:00:00Z,\n"),
        (
            "bad_prec.csv",
            b"id,big_id,amount,eff_date,recorded_at,meta\n1,1,12345.67,2026-12-13,2026-12-13T00:00:00Z,\n",
        ),
        (
            "bad_json.csv",
            b"id,big_id,amount,eff_date,recorded_at,meta\n1,1,1.00,2026-12-13,2026-12-13T00:00:00Z,{bad\n",
        ),
    ]
    for name, data in bad_payloads:
        ingestor.landing.objects[f"external/typed/{name}"] = data
    rejected_reports = ingestor.run(typed)
    assert len(rejected_reports) == len(bad_payloads)
    assert all(r.outcome == "rejected" and r.reason["code"] == "invalid_type" for r in rejected_reports)
