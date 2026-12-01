import logging

from crypto_market_data.common.logging_config import setup_logging
from crypto_market_data.ingestion.client import CoinGeckoClient
from crypto_market_data.ingestion.market_ingestion import MarketIngestion
from crypto_market_data.storage.local_storage import LocalBronzeStorage


def main():
    setup_logging()
    logger = logging.getLogger(__name__)

    client = CoinGeckoClient()

    try:
        storage = LocalBronzeStorage()

        ingestion = MarketIngestion(
            client=client,
            storage=storage,
        )

        result = ingestion.run()

        logger.info("Ingestion summary")
        logger.info("Run ID: %s", result["run_id"])
        logger.info(
            "Ingestion timestamp: %s",
            result["ingestion_timestamp"],
        )
        logger.info(
            "Market snapshot: %s",
            result["market_snapshot_path"],
        )
        logger.info(
            "Global market: %s",
            result["global_market_path"],
        )

    except Exception:
        logger.exception("Market ingestion execution failed")
        raise

    finally:
        client.close()


if __name__ == "__main__":
    main()
