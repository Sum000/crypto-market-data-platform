import logging
import sys
from collections import Counter
from pathlib import Path

import pyarrow.parquet as pq

from crypto_market_data.common.logging_config import setup_logging
from crypto_market_data.processing.historical_transformer import (
    HistoricalTransformer,
)

RUN_ID = "ff0389e72a1d4f40bf64b31667661ce6"
EXPECTED_COINS = 20


def main():
    setup_logging()
    logger = logging.getLogger(__name__)

    project_root = Path(__file__).resolve().parents[1]

    bronze_directory = project_root / "data" / "bronze" / "coingecko" / "historical"

    bronze_files = sorted(
        bronze_directory.glob(f"coin_id=*/ingestion_date=*/market_chart_{RUN_ID}.json")
    )

    if not bronze_files:
        logger.error("No historical Bronze files found for run %s", RUN_ID)
        return 1

    logger.info(
        "Starting historical batch transformation | run_id=%s | files=%s",
        RUN_ID,
        len(bronze_files),
    )

    if len(bronze_files) != EXPECTED_COINS:
        logger.warning(
            "Expected %s files but discovered %s",
            EXPECTED_COINS,
            len(bronze_files),
        )

    transformer = HistoricalTransformer()

    successful = []
    failed = []

    for bronze_file in bronze_files:
        coin_id = bronze_file.parent.parent.name.replace("coin_id=", "", 1)

        try:
            output_path = transformer.transform_file(bronze_file)

            # Independently inspect the generated Parquet file.
            table = pq.read_table(output_path)

            successful.append(
                {
                    "coin_id": coin_id,
                    "rows": table.num_rows,
                    "output_path": output_path,
                }
            )

            logger.info(
                "Coin transformation successful | coin_id=%s | rows=%s",
                coin_id,
                table.num_rows,
            )

        except Exception as exc:
            failed.append(
                {
                    "coin_id": coin_id,
                    "error": str(exc),
                }
            )

            logger.exception(
                "Coin transformation failed | coin_id=%s",
                coin_id,
            )

    logger.info("=" * 60)
    logger.info("HISTORICAL BATCH TRANSFORMATION SUMMARY")
    logger.info("=" * 60)

    logger.info("Run ID: %s", RUN_ID)
    logger.info("Bronze files discovered: %s", len(bronze_files))
    logger.info("Successful transformations: %s", len(successful))
    logger.info("Failed transformations: %s", len(failed))
    logger.info(
        "Total Silver rows: %s",
        sum(item["rows"] for item in successful),
    )

    row_counts = Counter(item["rows"] for item in successful)

    logger.info("Observation count distribution: %s", dict(row_counts))

    if failed:
        logger.error("Failed coins:")

        for item in failed:
            logger.error(
                "%s | %s",
                item["coin_id"],
                item["error"],
            )

    logger.info("=" * 60)

    if failed or len(successful) != EXPECTED_COINS:
        logger.error("Batch transformation completed with issues")
        return 1

    logger.info("All historical datasets transformed successfully")
    return 0


if __name__ == "__main__":
    sys.exit(main())
