import logging
import math
import sys
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from crypto_market_data.common.logging_config import setup_logging

RUN_ID = "ff0389e72a1d4f40bf64b31667661ce6"

EXPECTED_COINS = 20
EXPECTED_ROWS = 7287

EXPECTED_SCHEMA = pa.schema(
    [
        pa.field("coin_id", pa.string(), nullable=False),
        pa.field("observed_at", pa.timestamp("ms", tz="UTC"), nullable=False),
        pa.field("observation_date", pa.date32(), nullable=False),
        pa.field("price_usd", pa.float64()),
        pa.field("market_cap_usd", pa.float64()),
        pa.field("total_volume_usd", pa.float64()),
        pa.field("ingestion_run_id", pa.string(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


def validate_coin_dataset(file_path):
    """Validate one historical Silver Parquet dataset."""

    coin_id = file_path.parent.name.replace("coin_id=", "", 1)

    table = pq.read_table(file_path)
    rows = table.to_pylist()

    errors = []

    # 1. Schema validation
    if not table.schema.equals(EXPECTED_SCHEMA, check_metadata=False):
        errors.append("Unexpected Parquet schema")

    # 2. Non-empty dataset validation
    if table.num_rows == 0:
        errors.append("Dataset is empty")

    timestamps = []

    # 3. Row-level validation
    for row_number, row in enumerate(rows, start=1):

        # Coin ID validation
        if row["coin_id"] != coin_id:
            errors.append(f"Row {row_number}: coin_id does not match partition")

        # Run ID validation
        if row["ingestion_run_id"] != RUN_ID:
            errors.append(f"Row {row_number}: unexpected ingestion_run_id")

        # Timestamp validation
        observed_at = row["observed_at"]

        if observed_at is None:
            errors.append(f"Row {row_number}: observed_at is null")
        elif observed_at.utcoffset() is None:
            errors.append(f"Row {row_number}: observed_at is timezone-naive")
        else:
            if observed_at.utcoffset().total_seconds() != 0:
                errors.append(f"Row {row_number}: observed_at is not UTC")

            timestamps.append(observed_at)

            # Observation date validation
            if row["observation_date"] != observed_at.date():
                errors.append(f"Row {row_number}: observation_date mismatch")

        # Numeric field validation
        numeric_fields = [
            "price_usd",
            "market_cap_usd",
            "total_volume_usd",
        ]

        for field in numeric_fields:
            value = row[field]

            if value is None:
                errors.append(f"Row {row_number}: {field} is null")
            elif not isinstance(value, (int, float)):
                errors.append(f"Row {row_number}: {field} is not numeric")
            elif not math.isfinite(value):
                errors.append(f"Row {row_number}: {field} is not finite")

    # 4. Timestamp uniqueness
    if len(timestamps) != len(set(timestamps)):
        errors.append("Duplicate observation timestamps found")

    # 5. Timestamp ordering
    if timestamps != sorted(timestamps):
        errors.append("Observations are not chronologically sorted")

    return {
        "coin_id": coin_id,
        "rows": table.num_rows,
        "errors": errors,
        "passed": len(errors) == 0,
    }


def main():
    setup_logging()
    logger = logging.getLogger(__name__)

    project_root = Path(__file__).resolve().parents[1]

    silver_directory = project_root / "data" / "silver" / "coingecko"

    parquet_files = sorted(
        silver_directory.glob(f"coin_id=*/historical_{RUN_ID}.parquet")
    )

    logger.info("Starting Silver quality audit")
    logger.info("Run ID: %s", RUN_ID)
    logger.info("Parquet files discovered: %s", len(parquet_files))

    errors = []
    total_rows = 0
    row_distribution = Counter()
    validated_coins = set()

    # 6. File count validation
    if len(parquet_files) != EXPECTED_COINS:
        errors.append(
            f"Expected {EXPECTED_COINS} files, " f"found {len(parquet_files)}"
        )

    # 7. Validate each dataset independently
    for file_path in parquet_files:

        try:
            result = validate_coin_dataset(file_path)

            coin_id = result["coin_id"]

            if coin_id in validated_coins:
                errors.append(f"Duplicate coin dataset discovered: {coin_id}")

            validated_coins.add(coin_id)

            total_rows += result["rows"]
            row_distribution[result["rows"]] += 1

            if result["passed"]:
                logger.info(
                    "PASSED | coin_id=%s | rows=%s",
                    coin_id,
                    result["rows"],
                )
            else:
                logger.error(
                    "FAILED | coin_id=%s | issues=%s",
                    coin_id,
                    len(result["errors"]),
                )

                for error in result["errors"]:
                    errors.append(f"{coin_id}: {error}")

        except Exception as exc:
            error_message = f"{file_path}: Unable to validate Parquet file: {exc}"

            errors.append(error_message)

            logger.exception(
                "Audit failed for file: %s",
                file_path,
            )

    # 8. Overall dataset validation
    if len(validated_coins) != EXPECTED_COINS:
        errors.append(
            f"Expected {EXPECTED_COINS} unique coins, " f"found {len(validated_coins)}"
        )

    if total_rows != EXPECTED_ROWS:
        errors.append(f"Expected {EXPECTED_ROWS} total rows, " f"found {total_rows}")

    # 9. Final report
    logger.info("=" * 60)
    logger.info("SILVER QUALITY AUDIT SUMMARY")
    logger.info("=" * 60)

    logger.info("Run ID: %s", RUN_ID)
    logger.info("Files discovered: %s", len(parquet_files))
    logger.info("Unique coins: %s", len(validated_coins))
    logger.info("Total observations: %s", total_rows)

    logger.info("Observation distribution: %s", dict(row_distribution))

    logger.info("Audit issues: %s", len(errors))

    if errors:
        logger.error("SILVER QUALITY AUDIT FAILED")

        for error in errors:
            logger.error("AUDIT ISSUE: %s", error)

        return 1

    logger.info("SILVER QUALITY AUDIT PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
