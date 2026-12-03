import math
import sys
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from crypto_market_data.processing.market_snapshot_transformer import (
    MARKET_SNAPSHOT_SCHEMA,
)

RUN_ID = "a061747ff5464f1895eceb3646a3d9ef"
EXPECTED_COINS = 20

EXPECTED_NULL_COUNTS = {
    "price_change_24h_usd": 1,
    "price_change_percentage_24h": 1,
    "market_cap_change_24h_usd": 1,
    "market_cap_change_percentage_24h": 1,
    "max_supply": 12,
    "roi_times": 18,
    "roi_currency": 18,
    "roi_percentage": 18,
}

NUMERIC_COLUMNS = [
    "current_price_usd",
    "market_cap_usd",
    "fully_diluted_valuation_usd",
    "total_volume_usd",
    "high_24h_usd",
    "low_24h_usd",
    "price_change_24h_usd",
    "price_change_percentage_24h",
    "market_cap_change_24h_usd",
    "market_cap_change_percentage_24h",
    "circulating_supply",
    "total_supply",
    "max_supply",
    "ath_usd",
    "ath_change_percentage",
    "atl_usd",
    "atl_change_percentage",
    "roi_times",
    "roi_percentage",
]


def validate_file(file_path):
    errors = []

    table = pq.read_table(file_path)
    rows = table.to_pylist()

    if table.num_rows != EXPECTED_COINS:
        errors.append(f"Expected {EXPECTED_COINS} rows, found {table.num_rows}")

    if not table.schema.equals(MARKET_SNAPSHOT_SCHEMA):
        errors.append("Schema does not match the expected Silver schema")

    coin_ids = [row["coin_id"] for row in rows]

    if len(coin_ids) != len(set(coin_ids)):
        errors.append("Duplicate coin IDs found")

    if len(set(coin_ids)) != EXPECTED_COINS:
        errors.append(
            f"Expected {EXPECTED_COINS} unique coin IDs, " f"found {len(set(coin_ids))}"
        )

    for row in rows:
        if row["ingestion_run_id"] != RUN_ID:
            errors.append(f"Unexpected run ID for coin {row['coin_id']}")

        for field in ("ath_date", "atl_date", "last_updated", "ingested_at"):
            value = row[field]

            if value is None or value.tzinfo is None:
                errors.append(f"Missing or timezone-naive {field} for {row['coin_id']}")
            elif value.utcoffset().total_seconds() != 0:
                errors.append(f"Non-UTC {field} for {row['coin_id']}")

        for column in NUMERIC_COLUMNS:
            value = row[column]

            if value is not None:
                if isinstance(value, bool) or not isinstance(value, (int, float)):
                    errors.append(
                        f"Invalid numeric type in {column} for {row['coin_id']}"
                    )
                elif not math.isfinite(value):
                    errors.append(f"Non-finite value in {column} for {row['coin_id']}")

        roi_values = (
            row["roi_times"],
            row["roi_currency"],
            row["roi_percentage"],
        )

        if all(value is None for value in roi_values):
            pass
        elif any(value is None for value in roi_values):
            errors.append(f"Inconsistent ROI fields for {row['coin_id']}")

        if row["market_cap_rank"] is None or row["market_cap_rank"] <= 0:
            errors.append(f"Invalid market cap rank for {row['coin_id']}")

    actual_null_counts = {
        column: table.column(column).null_count for column in table.column_names
    }

    for column, expected_count in EXPECTED_NULL_COUNTS.items():
        actual_count = actual_null_counts[column]

        if actual_count != expected_count:
            errors.append(
                f"{column}: expected {expected_count} nulls, " f"found {actual_count}"
            )

    return {
        "rows": table.num_rows,
        "columns": len(table.column_names),
        "unique_coins": len(set(coin_ids)),
        "null_counts": actual_null_counts,
        "errors": errors,
    }


def main():
    base_path = Path("data/silver/coingecko/market_snapshots")

    files = list(base_path.glob(f"ingestion_date=*/market_snapshot_{RUN_ID}.parquet"))

    if len(files) != 1:
        print(f"ERROR: Expected exactly one Parquet file, found {len(files)}")
        return 1

    file_path = files[0]
    print(f"FILE: {file_path}")

    try:
        result = validate_file(file_path)
    except Exception as exc:
        print(f"AUDIT FAILED: {exc}")
        return 1

    print(f"ROWS: {result['rows']}")
    print(f"COLUMNS: {result['columns']}")
    print(f"UNIQUE COINS: {result['unique_coins']}")
    print(f"NULL COUNTS: {result['null_counts']}")

    if result["errors"]:
        print("\nAUDIT ISSUES:")
        for error in result["errors"]:
            print(f"- {error}")

        print("\nSILVER QUALITY AUDIT FAILED")
        return 1

    print("\nSILVER QUALITY AUDIT PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
