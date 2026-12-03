import logging
from pathlib import Path

from crypto_market_data.common.logging_config import setup_logging
from crypto_market_data.ingestion.client import CoinGeckoClient
from crypto_market_data.ingestion.historical_ingestion import (
    HistoricalIngestion,
)
from crypto_market_data.storage.local_storage import LocalBronzeStorage


def main():
    setup_logging()
    logger = logging.getLogger(__name__)

    client = CoinGeckoClient()

    try:
        storage = LocalBronzeStorage()

        market_snapshot_directory = storage.base_path / "market_snapshots"

        market_snapshot_files = sorted(
            market_snapshot_directory.glob("ingestion_date=*/market_snapshot_*.json"),
            key=lambda path: path.stat().st_mtime,
            reverse=True,
        )

        if not market_snapshot_files:
            raise FileNotFoundError(
                "No market snapshot found. Run market ingestion first."
            )

        market_snapshot_path = market_snapshot_files[0]

        logger.info(
            "Using market snapshot: %s",
            market_snapshot_path,
        )

        ingestion = HistoricalIngestion(
            client=client,
            storage=storage,
        )

        result = ingestion.run(
            market_snapshot_path=market_snapshot_path,
            days=365,
        )

        logger.info("Historical ingestion summary")
        logger.info("Run ID: %s", result["run_id"])
        logger.info("Total coins: %s", result["total_coins"])
        logger.info("Successful: %s", result["successful_count"])
        logger.info("Failed: %s", result["failed_count"])

        if result["failed"]:
            for item in result["failed"]:
                logger.error(
                    "Failed coin: %s | Error: %s",
                    item["coin_id"],
                    item["error"],
                )

    except Exception:
        logger.exception("Historical ingestion execution failed")
        raise

    finally:
        client.close()


if __name__ == "__main__":
    main()
