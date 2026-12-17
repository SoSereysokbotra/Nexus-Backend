"""Print a content checksum of every Gold table, for backfill and rollback evidence.

Uses Trino over HTTP (no Spark needed):

    uv run python scripts/gold_checksum.py --host 127.0.0.1 --port 8085
    uv run python scripts/gold_checksum.py --host 127.0.0.1 --port 8085 --output before.json

Each table's checksum is SHA-256 over the sorted rows (JSON encoded with decimal-safe
types), so two runs that publish the same rows give the same checksum regardless of row
order or snapshot ID.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import trino

GOLD_TABLES = (
    "monthly_revenue",
    "monthly_revenue_v2",
    "customer_360",
    "claims_analytics",
    "claim_outcomes",
    "policy_performance",
    "payment_delinquency",
)


def _encode(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, dict):
        return {str(k): _encode(v) for k, v in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [_encode(v) for v in value]
    return value


def checksum(conn: Any, table: str) -> dict[str, object]:
    cursor = conn.cursor()
    cursor.execute(f'SELECT * FROM gold."{table}"')
    columns = [column[0] for column in cursor.description]
    rows = [[_encode(value) for value in row] for row in cursor.fetchall()]
    rows.sort(key=lambda row: json.dumps(row, sort_keys=True, separators=(",", ":")))
    payload = json.dumps(rows, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return {"rows": len(rows), "sha256": hashlib.sha256(payload).hexdigest(), "columns": columns}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8085)
    parser.add_argument("--tables", nargs="+", default=list(GOLD_TABLES))
    parser.add_argument("--output", help="optional JSON file to write the result to")
    args = parser.parse_args()

    conn = trino.dbapi.connect(host=args.host, port=args.port, user="edl-checksum", catalog="lake")
    try:
        result = {table: checksum(conn, table) for table in args.tables}
    finally:
        conn.close()
    payload = json.dumps(result, indent=2, sort_keys=True)
    if args.output:
        Path(args.output).write_text(payload + "\n", encoding="utf-8")
    print(payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
