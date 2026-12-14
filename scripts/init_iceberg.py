"""Create the Iceberg namespaces, each in its own bucket (spec §15.4.2, ADR-024).

    docker compose --profile spark,catalog,lake run --rm spark /opt/edl/scripts/init_iceberg.py

The catalog's own `warehouse` is only a fallback; every namespace gets an explicit LOCATION in
its layer's bucket, so a table created without one still lands in the right place. Running it
again is harmless.
"""

from __future__ import annotations

import sys

from pyspark.sql import SparkSession

from processing.common import paths

NAMESPACES = {
    "bronze": "BUCKET_BRONZE",  # only the Iceberg CDC tables; batch Bronze is plain Parquet
    "silver": "BUCKET_SILVER",
    "gold": "BUCKET_GOLD",
}


def main() -> int:
    spark = SparkSession.builder.appName("edl-init-iceberg").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for namespace, env in NAMESPACES.items():
        # The bucket root with its slash, as in spec §15.4.2: the metastore turns a bare
        # `s3a://bronze` into an empty Hadoop path and refuses it.
        location = paths.layer(env) + "/"
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{namespace} LOCATION '{location}'")
        print(f"namespace lake.{namespace} at {location}")
    for row in spark.sql("SHOW NAMESPACES IN lake").collect():
        print(f"  {row[0]}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
