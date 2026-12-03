import math
import sys
from pathlib import Path

import pyarrow.parquet as pq

from crypto_market_data.processing.global_market_transformer import (
    GLOBAL_SNAPSHOT_SCHEMA,
    GLOBAL_CURRENCY_METRICS_SCHEMA,
    GLOBAL_MARKET_DOMINANCE_SCHEMA,
)

RUN_ID = "a061747ff5464f1895eceb3646a3d9ef"
EXPECTED_CURRENCY_ROWS = 126
EXPECTED_DOMINANCE_ROWS = 10

BASE_PATH = Path("data/silver/coingecko/global_market")
INGESTION_DATE = "2026-12-01"

DATASETS = {
    "snapshots": {
        "filename": f"global_snapshot_{RUN_ID}.parquet",
        "schema": GLOBAL_SNAPSHOT_SCHEMA,
        "expected_rows": 1,
    },
    "currency_metrics": {
        "filename": f"global_currency_metrics_{RUN_ID}.parquet",
        "schema": GLOBAL_CURRENCY_METRICS_SCHEMA,
        "expected_rows": EXPECTED_CURRENCY_ROWS,
    },
    "market_dominance": {
        "filename": f"market_dominance_{RUN_ID}.parquet",
        "schema": GLOBAL_MARKET_DOMINANCE_SCHEMA,
        "expected_rows": EXPECTED_DOMINANCE_ROWS,
    },
}


def check_utc_timestamp(value, field_name, row_identifier, errors):
    if value is None:
        errors.append(f"{field_name} is null for {row_identifier}")
        return

    if value.tzinfo is None or value.utcoffset() is None:
        errors.append(f"{field_name} is timezone-naive for {row_identifier}")
    elif value.utcoffset().total_seconds() != 0:
        errors.append(f"{field_name} is not UTC for {row_identifier}")


def check_numeric(value, field_name, row_identifier, errors):
    if value is None:
        errors.append(f"{field_name} is null for {row_identifier}")
    elif isinstance(value, bool) or not isinstance(value, (int, float)):
        errors.append(f"{field_name} is not numeric for {row_identifier}")
    elif not math.isfinite(value):
        errors.append(f"{field_name} is not finite for {row_identifier}")


def validate_snapshot(table, errors):
    if table.num_rows != 1:
        errors.append(f"Snapshot: expected 1 row, found {table.num_rows}")

    for row in table.to_pylist():
        identifier = row["ingestion_run_id"]

        for field in ("source_updated_at", "ingested_at"):
            check_utc_timestamp(row[field], field, identifier, errors)

        for field in (
            "active_cryptocurrencies",
            "upcoming_icos",
            "ongoing_icos",
            "ended_icos",
            "markets",
            "fear_and_greed_value",
        ):
            value = row[field]
            if value is None or value < 0:
                errors.append(f"Invalid {field} in global snapshot")

        for field in (
            "market_cap_change_percentage_24h_usd",
            "volume_change_percentage_24h_usd",
        ):
            check_numeric(
                value=row[field],
                field_name=field,
                row_identifier=identifier,
                errors=errors,
            )

        if (
            not isinstance(row["fear_and_greed_sentiment"], str)
            or not row["fear_and_greed_sentiment"].strip()
        ):
            errors.append("Invalid fear-and-greed sentiment")

        if identifier != RUN_ID:
            errors.append(f"Unexpected snapshot run ID: {identifier}")


def validate_currency_metrics(table, errors):
    rows = table.to_pylist()

    if len(rows) != EXPECTED_CURRENCY_ROWS:
        errors.append(
            f"Currency metrics: expected {EXPECTED_CURRENCY_ROWS} rows, "
            f"found {len(rows)}"
        )

    keys = set()
    metric_counts = {}

    for row in rows:
        identifier = row["ingestion_run_id"]
        key = (identifier, row["metric_name"], row["currency"])

        if key in keys:
            errors.append(f"Duplicate currency metric key: {key}")
        keys.add(key)

        if identifier != RUN_ID:
            errors.append(f"Unexpected currency metric run ID: {identifier}")

        if row["metric_name"] not in ("total_market_cap", "total_volume"):
            errors.append(f"Unexpected metric name: {row['metric_name']}")

        if not row["currency"] or not row["currency"].strip():
            errors.append("Empty currency key")

        check_numeric(row["value"], "value", row["currency"], errors)

        for field in ("source_updated_at", "ingested_at"):
            check_utc_timestamp(row[field], field, row["currency"], errors)

        metric_counts[row["metric_name"]] = metric_counts.get(row["metric_name"], 0) + 1

    if metric_counts != {
        "total_market_cap": 63,
        "total_volume": 63,
    }:
        errors.append(f"Unexpected currency metric distribution: {metric_counts}")


def validate_market_dominance(table, errors):
    rows = table.to_pylist()

    if len(rows) != EXPECTED_DOMINANCE_ROWS:
        errors.append(
            f"Market dominance: expected {EXPECTED_DOMINANCE_ROWS} rows, "
            f"found {len(rows)}"
        )

    assets = set()

    for row in rows:
        identifier = row["ingestion_run_id"]
        asset = row["asset"]

        if identifier != RUN_ID:
            errors.append(f"Unexpected dominance run ID: {identifier}")

        if not asset or not asset.strip():
            errors.append("Empty dominance asset")

        if asset in assets:
            errors.append(f"Duplicate dominance asset: {asset}")
        assets.add(asset)

        check_numeric(
            row["market_cap_percentage"],
            "market_cap_percentage",
            asset,
            errors,
        )

        for field in ("source_updated_at", "ingested_at"):
            check_utc_timestamp(row[field], field, asset, errors)

        value = row["market_cap_percentage"]
        if value is not None and not 0 <= value <= 100:
            errors.append(f"Invalid dominance percentage for {asset}: {value}")


def main():
    errors = []
    tables = {}

    print("GLOBAL MARKET SILVER QUALITY AUDIT")
    print("=" * 55)

    for name, config in DATASETS.items():
        file_path = (
            BASE_PATH / name / f"ingestion_date={INGESTION_DATE}" / config["filename"]
        )

        if not file_path.is_file():
            errors.append(f"Missing file: {file_path}")
            continue

        try:
            table = pq.read_table(file_path)
            tables[name] = table

            print(f"\nDATASET: {name}")
            print(f"ROWS: {table.num_rows}")
            print(f"COLUMNS: {len(table.column_names)}")

            if not table.schema.equals(config["schema"]):
                errors.append(f"{name}: schema mismatch")

            if table.num_rows != config["expected_rows"]:
                errors.append(
                    f"{name}: expected {config['expected_rows']} rows, "
                    f"found {table.num_rows}"
                )

            null_counts = {
                column: table.column(column).null_count for column in table.column_names
            }

            print(f"NULL COUNTS: {null_counts}")

            if any(null_counts.values()):
                errors.append(f"{name}: unexpected null values")

        except Exception as exc:
            errors.append(f"{name}: unable to read Parquet file: {exc}")

    if len(tables) == 3:
        validate_snapshot(tables["snapshots"], errors)
        validate_currency_metrics(tables["currency_metrics"], errors)
        validate_market_dominance(tables["market_dominance"], errors)

        # Verify common operational metadata across all outputs.
        metadata_rows = [row for table in tables.values() for row in table.to_pylist()]

        run_ids = {row["ingestion_run_id"] for row in metadata_rows}
        ingestion_times = {row["ingested_at"] for row in metadata_rows}
        source_times = {row["source_updated_at"] for row in metadata_rows}

        if run_ids != {RUN_ID}:
            errors.append(f"Inconsistent run IDs: {run_ids}")

        if len(ingestion_times) != 1:
            errors.append("Inconsistent ingestion timestamps")

        if len(source_times) != 1:
            errors.append("Inconsistent source update timestamps")

    print("\n" + "=" * 55)

    if errors:
        print(f"AUDIT ISSUES: {len(errors)}")
        for error in errors:
            print(f"- {error}")

        print("\nGLOBAL MARKET SILVER QUALITY AUDIT FAILED")
        return 1

    print("AUDIT ISSUES: 0")
    print("GLOBAL MARKET SILVER QUALITY AUDIT PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
