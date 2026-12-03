import logging
import pyarrow.parquet as pq

from crypto_market_data.common.logging_config import setup_logging
from crypto_market_data.processing.historical_transformer import (
    HistoricalTransformer,
)

RUN_ID = "ff0389e72a1d4f40bf64b31667661ce6"


def main():
    setup_logging()
    logger = logging.getLogger(__name__)

    from pathlib import Path

    project_root = Path(__file__).resolve().parents[1]

    bronze_directory = (
        project_root
        / "data"
        / "bronze"
        / "coingecko"
        / "historical"
        / "coin_id=binancecoin"
    )

    bronze_files = list(
        bronze_directory.glob(f"ingestion_date=*/market_chart_{RUN_ID}.json")
    )

    if len(bronze_files) != 1:
        raise FileNotFoundError(f"Expected one Bronze file, found {len(bronze_files)}")

    transformer = HistoricalTransformer()

    output_path = transformer.transform_file(bronze_files[0])

    table = pq.read_table(output_path)

    logger.info("Silver validation")
    logger.info("Output: %s", output_path)
    logger.info("Rows: %s", table.num_rows)
    logger.info("Columns: %s", table.column_names)
    logger.info("Schema:\n%s", table.schema)

    print("\nFirst five rows:")
    for row in table.slice(0, 5).to_pylist():
        print(row)


if __name__ == "__main__":
    main()
