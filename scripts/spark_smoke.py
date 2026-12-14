"""Smoke test of the Spark container: session, S3A, and the Iceberg catalog (spec §15.4.1).

    docker compose --profile spark,catalog,lake run --rm spark /opt/edl/scripts/spark_smoke.py

Checks what the conformance suite needs before any job runs:
1. Spark starts and answers a query;
2. `s3a://` writes and reads (item 4 of the suite);
3. the Iceberg catalog answers and can create, append, read and MERGE a table (item 5).

Every step prints a line with what it did, so a failure says which layer is broken. What it
writes is removed at the end: the table is dropped with PURGE (its files too) and the Parquet
folder is deleted, so the silver bucket holds no smoke data afterwards.
"""

from __future__ import annotations

import sys

from pyspark.sql import SparkSession

from processing.common import paths


def main() -> int:
    spark = SparkSession.builder.appName("edl-spark-smoke").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    print(f"1/3 spark {spark.version} is up")
    spark.sql("SELECT 1 AS one").collect()

    location = paths.layer("BUCKET_SILVER", "_smoke", "parquet")
    frame = spark.createDataFrame([(1, "a"), (2, "b")], "id bigint, label string")
    frame.write.mode("overwrite").parquet(location)
    read_back = spark.read.parquet(location)
    rows = read_back.count()
    print(f"2/3 s3a wrote and read {rows} rows at {location}")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.smoke")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS lake.smoke.check (
            id bigint, label string, updated_at timestamp
        ) USING iceberg
        LOCATION '{paths.table_location("silver", "_smoke_check")}'
        """
    )
    spark.sql("DELETE FROM lake.smoke.check")
    spark.sql("INSERT INTO lake.smoke.check VALUES (1, 'a', current_timestamp()), (2, 'b', current_timestamp())")
    spark.sql(
        """
        MERGE INTO lake.smoke.check t USING (
            SELECT 2 AS id, 'updated' AS label, current_timestamp() AS updated_at
            UNION ALL SELECT 3, 'new', current_timestamp()
        ) s ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET label = s.label, updated_at = s.updated_at
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    merged = spark.table("lake.smoke.check").orderBy("id")
    labels = [row["label"] for row in merged.collect()]
    assert labels == ["a", "updated", "new"], labels
    print(f"3/3 iceberg catalog: create, insert and merge gave {labels}")

    spark.sql("DROP TABLE lake.smoke.check PURGE")
    spark.sql("DROP NAMESPACE lake.smoke")
    _delete(spark, paths.layer("BUCKET_SILVER", "_smoke"))
    print("ok: spark, s3a and the iceberg catalog all work")
    spark.stop()
    return 0


def _delete(spark: SparkSession, uri: str) -> None:
    """Removes a folder through Spark's own S3A filesystem, with the job's credentials."""
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).delete(path, True)


if __name__ == "__main__":
    sys.exit(main())
