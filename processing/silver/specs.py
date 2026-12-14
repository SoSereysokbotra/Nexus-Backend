"""What each Silver table is (spec §7.1, §7.2, §6.4).

One entry per entity: the contract it comes from, where its Iceberg table lives, whether it is
partitioned, and how a Bronze row is standardized. The load itself is the same for all of
them (:mod:`processing.silver.loader`), so a new table is a few lines here plus a rule file.

Standardization is what §7.1 asks for: trim strings, lower-case emails, upper-case enum codes,
and cast to the contract's types. Bronze keeps the source's values; Silver is the layer that
promises a shape.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.common import paths


def _identity(df: DataFrame) -> DataFrame:
    return df


def customers(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("customer_id").cast("bigint").alias("customer_id"),
        F.trim("first_name").alias("first_name"),
        F.trim("last_name").alias("last_name"),
        F.lower(F.trim("email")).alias("email"),
        F.trim("phone").alias("phone"),
        F.col("date_of_birth").cast("date").alias("date_of_birth"),
        F.trim("address_line").alias("address_line"),
        F.trim("city").alias("city"),
        F.upper(F.trim("country_code")).alias("country_code"),
        F.col("registration_date").cast("date").alias("registration_date"),
        F.col("created_at").cast("timestamp").alias("created_at"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        F.col("deleted_at").cast("timestamp").alias("deleted_at"),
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


SPECS: dict[str, EntitySpec] = {
    "customers": EntitySpec(
        contract="crm.customers",
        table_name="customers",
        standardize=customers,
        deleted_at="deleted_at",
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
        notes="Small dimension, one row per policy (§6.4); no partition.",
    ),
    "payments": EntitySpec(
        contract="payment.payments",
        table_name="payments",
        standardize=payments,
        partition="months(due_date)",
        notes="The highest-volume table; partitioned by billing month (§6.4).",
    ),
}

# The order `--tables all` builds in: a cross-system orphan rule (§8.3) reads another Silver
# table, so that table has to be built first — customers before policies (POL-004), policies
# before payments (PAY-004). claims refers to no Silver table, so it has no constraint.
BUILD_ORDER: tuple[str, ...] = (
    "customers",
    "country_region",
    "policies",
    "payments",
    "claims",
)
