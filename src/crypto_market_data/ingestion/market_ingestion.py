import logging
from datetime import datetime, timezone

from crypto_market_data.ingestion.client import CoinGeckoClient
from crypto_market_data.storage.local_storage import LocalBronzeStorage

logger = logging.getLogger(__name__)


class MarketIngestion:
    """Coordinate current market and global data ingestion."""

    def __init__(self, client=None, storage=None):
        self.client = client or CoinGeckoClient()
        self.storage = storage or LocalBronzeStorage()

    def run(self):
        """
        Fetch market and global data and persist both in Bronze.

        Returns:
            Dictionary containing the run ID and saved file paths.
        """

        run_id = self.storage.generate_run_id()
        ingestion_timestamp = datetime.now(timezone.utc)

        logger.info(
            "Market ingestion started | run_id=%s",
            run_id,
        )

        try:
            # Fetch top cryptocurrency market data.
            market_data = self.client.get_markets()

            market_path = self.storage.write_json(
                dataset="market_snapshots",
                payload=market_data,
                endpoint="coins/markets",
                run_id=run_id,
                ingestion_timestamp=ingestion_timestamp,
            )

            logger.info(
                "Market snapshot ingestion completed | records=%s",
                len(market_data),
            )

            # Fetch global cryptocurrency market statistics.
            global_data = self.client.get_global_market_data()

            global_path = self.storage.write_json(
                dataset="global_market",
                payload=global_data,
                endpoint="global",
                run_id=run_id,
                ingestion_timestamp=ingestion_timestamp,
            )

            logger.info("Global market ingestion completed")

            result = {
                "run_id": run_id,
                "ingestion_timestamp": ingestion_timestamp.isoformat(),
                "market_snapshot_path": market_path,
                "global_market_path": global_path,
            }

            logger.info(
                "Market ingestion completed successfully | run_id=%s",
                run_id,
            )

            return result

        except Exception:
            logger.exception(
                "Market ingestion failed | run_id=%s",
                run_id,
            )
            raise
