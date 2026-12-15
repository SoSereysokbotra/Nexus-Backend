"""What each Silver table is (spec §7.1, §7.2, §6.4).

One entry per entity: the contract it comes from, where its Iceberg table lives, whether it is
partitioned, and how a Bronze row is standardized. The load itself is the same for all of
them (:mod:`processing.silver.loader`), so a new table is a few lines here plus a rule file.

Standardization is what §7.1 asks for: trim strings, lower-case emails, upper-case enum codes,
and cast to the contract's types. Bronze keeps the source's values; Silver is the layer that
promises a shape.

A document source is flattened here: the claims standardizer reads the claim out of Bronze's
``_raw_document`` and returns one row per contract column, plus the derived ``closed_at`` and
the parsed history the lifecycle rule (CLM-004) and the child table need.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from processing.common import paths

COUNTRY_DIAL_CODES: dict[str, str] = {
    "US": "1",
    "CA": "1",
    "GB": "44",
    "AU": "61",
    "DE": "49",
    "FR": "33",
    "NZ": "64",
    "IE": "353",
    "NL": "31",
    "ES": "34",
    "IT": "39",
    "JP": "81",
    "SG": "65",
    "IN": "91",
}


def _normalized_phone() -> tuple[Column, Column]:
    """Normalizes ``phone`` to E.164 where possible; keeps the trimmed original and flags it (§7.1)."""
    trimmed = F.trim("phone")
    base = F.regexp_replace(trimmed, r"(?i)\s*(?:x|ext\.?)\s*\d+$", "")
    country = F.upper(F.trim("country_code"))
    dial_pairs = [expr for code, dial in COUNTRY_DIAL_CODES.items() for expr in (F.lit(code), F.lit(dial))]
    dial = F.create_map(*dial_pairs)[country]

    plus_cleaned = F.concat(
        F.lit("+"),
        F.regexp_replace(F.regexp_replace(base, r"^\+(\d{1,3})\s*\(0\)", "+$1"), r"[^0-9]", ""),
    )
    idd_cleaned = F.concat(F.lit("+"), F.regexp_replace(F.regexp_replace(base, r"^00+", ""), r"[^0-9]", ""))
    nat_digits = F.regexp_replace(base, r"[^0-9]", "")
    nanp_candidate = (
        F.when(F.length(nat_digits) == 10, F.concat(F.lit("+1"), nat_digits))
        .when((F.length(nat_digits) == 11) & nat_digits.startswith("1"), F.concat(F.lit("+"), nat_digits))
        .otherwise(F.lit(None).cast("string"))
    )
    intl_candidate = F.concat(F.lit("+"), dial, F.regexp_replace(nat_digits, r"^0", ""))

    candidate = (
        F.when(trimmed.isNull() | (trimmed == ""), F.lit(None).cast("string"))
        .when(base.startswith("+"), plus_cleaned)
        .when(base.startswith("00"), idd_cleaned)
        .when(dial == F.lit("1"), nanp_candidate)
        .when(dial.isNotNull(), intl_candidate)
        .otherwise(F.lit(None).cast("string"))
    )
    valid = candidate.isNotNull() & candidate.rlike(r"^\+[1-9]\d{7,14}$")
    phone = (
        F.when(trimmed.isNull() | (trimmed == ""), F.lit(None).cast("string")).when(valid, candidate).otherwise(trimmed)
    )
    flag = F.when(trimmed.isNull() | (trimmed == ""), F.lit(None).cast("boolean")).otherwise(valid)
    return phone, flag


def _identity(df: DataFrame) -> DataFrame:
    return df


def customers(df: DataFrame) -> DataFrame:
    phone, phone_valid = _normalized_phone()
    return df.select(
        F.col("customer_id").cast("bigint").alias("customer_id"),
        F.trim("first_name").alias("first_name"),
        F.trim("last_name").alias("last_name"),
        F.lower(F.trim("email")).alias("email"),
        phone.alias("phone"),
        F.col("date_of_birth").cast("date").alias("date_of_birth"),
        F.trim("address_line").alias("address_line"),
        F.trim("city").alias("city"),
        F.upper(F.trim("country_code")).alias("country_code"),
        F.col("registration_date").cast("date").alias("registration_date"),
        F.col("created_at").cast("timestamp").alias("created_at"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        F.col("deleted_at").cast("timestamp").alias("deleted_at"),
        phone_valid.alias("_dq_phone_valid"),
        *BRONZE_METADATA,
    )


def country_region(df: DataFrame) -> DataFrame:
    return df.select(
        F.upper(F.trim("country_code")).alias("country_code"),
        F.trim("country_name").alias("country_name"),
        F.trim("region").alias("region"),
        F.trim("sub_region").alias("sub_region"),
        *BRONZE_METADATA,
    )


def policies(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("policy_id").cast("bigint").alias("policy_id"),
        F.trim("policy_number").alias("policy_number"),
        F.col("customer_id").cast("bigint").alias("customer_id"),
        F.upper(F.trim("policy_type")).alias("policy_type"),
        F.col("premium_amount").cast("decimal(12,2)").alias("premium_amount"),
        F.upper(F.trim("billing_frequency")).alias("billing_frequency"),
        F.col("start_date").cast("date").alias("start_date"),
        F.col("end_date").cast("date").alias("end_date"),
        F.upper(F.trim("status")).alias("status"),
        F.col("created_at").cast("timestamp").alias("created_at"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        F.col("deleted_at").cast("timestamp").alias("deleted_at"),
        *BRONZE_METADATA,
    )


def payments(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("payment_id").cast("bigint").alias("payment_id"),
        F.col("policy_id").cast("bigint").alias("policy_id"),
        F.col("customer_id").cast("bigint").alias("customer_id"),
        F.col("amount").cast("decimal(12,2)").alias("amount"),
        F.upper(F.trim("currency")).alias("currency"),
        F.col("due_date").cast("date").alias("due_date"),
        F.col("payment_date").cast("timestamp").alias("payment_date"),
        F.upper(F.trim("method")).alias("method"),
        F.upper(F.trim("status")).alias("status"),
        F.col("created_at").cast("timestamp").alias("created_at"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        *BRONZE_METADATA,
    )


# The claim document as Silver reads it out of _raw_document (§4.5). BSON values stay in their
# extended-JSON wrappers inside the document (§5.1), so those field names carry a "$"; the array
# element types are spelled out because from_json needs a schema.
CLAIM_DOCUMENT = """
struct<
  customer_id: bigint,
  policy_id: bigint,
  claim_type: string,
  incident_date: string,
  filed_at: struct<`$date`: string>,
  claim_amount: struct<`$numberDecimal`: string>,
  approved_amount: struct<`$numberDecimal`: string>,
  status: string,
  status_history: array<struct<status: string, at: struct<`$date`: string>>>,
  adjuster: struct<id: string, name: string>,
  documents: array<struct<type: string, uri: string>>
>
"""
# The statuses that take a claim out of the open set: its decision, or its payment (§4.7.1).
CLOSED_STATUSES = ("APPROVED", "REJECTED", "PAID")


def _claim_history_json(history: Column) -> Column:
    """status_history as the contract's json column: ``[{status, at}]``, ``at`` in ISO 8601 UTC."""
    events = F.transform(
        history,
        lambda event: F.struct(
            F.upper(F.trim(event["status"])).alias("status"),
            F.date_format(event["at"]["$date"].cast("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("at"),
        ),
    )
    return F.coalesce(F.to_json(events), F.lit("[]"))


def _closed_at(history: Column) -> Column:
    """When the claim left the open set: the earliest APPROVED, REJECTED or PAID event (§7.1)."""
    decided = F.filter(history, lambda event: F.upper(F.trim(event["status"])).isin(*CLOSED_STATUSES))
    return F.array_min(F.transform(decided, lambda event: event["at"]["$date"].cast("timestamp")))


def claims(df: DataFrame) -> DataFrame:
    document = F.from_json(F.col("_raw_document"), CLAIM_DOCUMENT)
    history = document["status_history"]
    return df.select(
        F.col("_id"),
        F.trim("claim_id").alias("claim_id"),
        document["customer_id"].cast("bigint").alias("customer_id"),
        document["policy_id"].cast("bigint").alias("policy_id"),
        F.upper(F.trim(document["claim_type"])).alias("claim_type"),
        document["incident_date"].cast("date").alias("incident_date"),
        document["filed_at"]["$date"].cast("timestamp").alias("filed_at"),
        document["claim_amount"]["$numberDecimal"].cast("decimal(12,2)").alias("claim_amount"),
        document["approved_amount"]["$numberDecimal"].cast("decimal(12,2)").alias("approved_amount"),
        F.upper(F.trim(document["status"])).alias("status"),
        _claim_history_json(history).alias("status_history"),
        F.to_json(document["adjuster"]).alias("adjuster"),
        F.coalesce(F.to_json(document["documents"]), F.lit("[]")).alias("documents"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        _closed_at(history).alias("closed_at"),
        # Check columns, not Silver columns: the lifecycle rule (CLM-004) reads the parsed
        # history, and the child table is built from it (§7.1).
        history.alias("__claim_history"),
        *BRONZE_METADATA,
        # The quarantine record keeps the original document (§8.4); the loader selects the
        # table's own columns, so this reaches quarantine only.
        "_raw_document",
    )


# The Bronze metadata a Silver row keeps for lineage: which record, batch and version it is.
# Names, not `F.col(...)`: a Column needs a running SparkContext, and this module is imported
# before the job starts its session.
BRONZE_METADATA = (
    "_record_id",
    "_source_system",
    "_source_entity",
    "_batch_id",
    "_ingested_at",
    "_source_version",
)


@dataclass(frozen=True)
class EntitySpec:
    contract: str  # crm.customers
    table_name: str  # customers
    standardize: Callable[[DataFrame], DataFrame]
    namespace: str = "silver"
    partition: str | None = None
    # A column that says "this record was deleted at the source"; `_is_deleted` follows it.
    deleted_at: str | None = None
    # Columns Silver derives that the contract does not have, as (name, Spark type).
    extra_columns: tuple[tuple[str, str], ...] = ()
    # Child tables derived from the same rows in the same run (§7.1).
    derived: tuple[DerivedTable, ...] = ()
    notes: str = ""

    @property
    def entity(self) -> str:
        """The rule-file name: the entity part of the contract (`customers`)."""
        return self.contract.rsplit(".", 1)[-1]

    @property
    def table(self) -> str:
        return f"lake.{self.namespace}.{self.table_name}"

    @property
    def location(self) -> str:
        return paths.table_location(self.namespace, self.table_name)

    @property
    def quarantine_table(self) -> str:
        return f"lake.{self.namespace}.quarantine_{self.table_name}"

    @property
    def quarantine_location(self) -> str:
        return paths.table_location(self.namespace, f"quarantine_{self.table_name}")


@dataclass(frozen=True)
class DerivedTable:
    """A child table Silver derives from another one in the same run (§7.1, §7.2).

    It has its own columns and key, and is written with the same guarded MERGE, so it is as
    idempotent as the table it comes from."""

    table_name: str  # claim_status_events
    key: tuple[str, ...]  # the MERGE key, in column order
    columns: tuple[tuple[str, str], ...]  # (name, Spark type), complete
    standardize: Callable[[DataFrame], DataFrame]
    namespace: str = "silver"
    notes: str = ""

    @property
    def table(self) -> str:
        return f"lake.{self.namespace}.{self.table_name}"

    @property
    def location(self) -> str:
        return paths.table_location(self.namespace, self.table_name)


def claim_status_events(claims: DataFrame) -> DataFrame:
    """One row per (claim_id, status change), flattened from the claim's history (§7.1).

    The history is append-only at the source, so an event, once written, keeps its values; the
    guarded MERGE refreshes it from the claim version that produced it.
    """
    return claims.select(
        F.col("claim_id"),
        F.posexplode("__claim_history").alias("position", "event"),
        F.col("_source_version"),
        F.col("_last_updated_at"),
    ).select(
        F.col("claim_id"),
        (F.col("position") + 1).cast("int").alias("sequence"),
        F.upper(F.trim(F.col("event")["status"])).alias("status"),
        F.col("event")["at"]["$date"].cast("timestamp").alias("changed_at"),
        F.col("_source_version"),
        F.col("_last_updated_at"),
    )


CLAIM_STATUS_EVENTS = DerivedTable(
    table_name="claim_status_events",
    key=("claim_id", "sequence"),
    columns=(
        ("claim_id", "string"),
        ("sequence", "int"),
        ("status", "string"),
        ("changed_at", "timestamp"),
        ("_source_version", "bigint"),
        ("_last_updated_at", "timestamp"),
    ),
    standardize=claim_status_events,
    notes="The child table of silver.claims; 1 row per status change (§7.1, §7.2).",
)


SPECS: dict[str, EntitySpec] = {
    "customers": EntitySpec(
        contract="crm.customers",
        table_name="customers",
        standardize=customers,
        deleted_at="deleted_at",
        extra_columns=(("_dq_phone_valid", "boolean"), ("_dq_orphan", "boolean")),
        notes="Small dimension, one row per customer (§6.4).",
    ),
    "country_region": EntitySpec(
        contract="external.country_region",
        table_name="country_region",
        standardize=country_region,
        notes="Reference data: the latest valid delivery wins (§5.5).",
    ),
    "policies": EntitySpec(
        contract="policy.policies",
        table_name="policies",
        standardize=policies,
        deleted_at="deleted_at",
        extra_columns=(("_dq_orphan", "boolean"),),
        notes="Small dimension, one row per policy (§6.4); no partition.",
    ),
    "payments": EntitySpec(
        contract="payment.payments",
        table_name="payments",
        standardize=payments,
        partition="months(due_date)",
        extra_columns=(("_dq_orphan", "boolean"),),
        notes="The highest-volume table; partitioned by billing month (§6.4).",
    ),
    "claims": EntitySpec(
        contract="claims.claims",
        table_name="claims",
        standardize=claims,
        partition="months(filed_at)",
        extra_columns=(("closed_at", "timestamp"),),
        derived=(CLAIM_STATUS_EVENTS,),
        notes="Flattened out of _raw_document; partitioned by filing month (§6.4, §7.1).",
    ),
}

# The order `--tables all` builds in: a reference rule reads another Silver table, so that
# table has to be built first — country_region before customers (CUS-004), customers before
# policies (POL-004), policies before payments (PAY-004). claims refers to no Silver table.
BUILD_ORDER: tuple[str, ...] = (
    "country_region",
    "customers",
    "policies",
    "payments",
    "claims",
)
