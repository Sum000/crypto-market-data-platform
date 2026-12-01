import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from crypto_market_data.ingestion.client import CoinGeckoClient
from crypto_market_data.storage.local_storage import LocalBronzeStorage

logger = logging.getLogger(__name__)


class HistoricalIngestion:
    """Ingest historical cryptocurrency market data into Bronze."""

    def __init__(self, client=None, storage=None):
        self.client = client or CoinGeckoClient()
        self.storage = storage or LocalBronzeStorage()

    @staticmethod
    def _read_coin_ids(market_snapshot_path):
        """Extract unique cryptocurrency IDs from a Bronze market snapshot."""

        market_snapshot_path = Path(market_snapshot_path)

        if not market_snapshot_path.is_file():
            raise FileNotFoundError(
                f"Market snapshot not found: {market_snapshot_path}"
            )

        with market_snapshot_path.open(encoding="utf-8") as file:
            snapshot = json.load(file)

        market_data = snapshot.get("data")

        if not isinstance(market_data, list):
            raise ValueError("Market snapshot data must be a list")

        coin_ids = []
        seen_ids = set()

        for coin in market_data:
            if not isinstance(coin, dict):
                raise ValueError("Each market record must be a dictionary")

            coin_id = coin.get("id")

            if not isinstance(coin_id, str) or not coin_id.strip():
                raise ValueError("Market record contains an invalid coin ID")

            if coin_id not in seen_ids:
                coin_ids.append(coin_id)
                seen_ids.add(coin_id)

        if not coin_ids:
            raise ValueError("No cryptocurrency IDs found in market snapshot")

        return coin_ids

    def run(self, market_snapshot_path, days=365):
        """
        Fetch and persist historical data for each cryptocurrency.

        Returns:
            Dictionary containing run details and per-coin results.
        """

        if not isinstance(days, int) or isinstance(days, bool) or days <= 0:
            raise ValueError("days must be a positive integer")

        coin_ids = self._read_coin_ids(market_snapshot_path)

        run_id = self.storage.generate_run_id()
        ingestion_timestamp = datetime.now(timezone.utc)

        successful = []
        failed = []

        logger.info(
            "Historical ingestion started | run_id=%s | coins=%s | days=%s",
            run_id,
            len(coin_ids),
            days,
        )

        for coin_id in coin_ids:
            try:
                logger.info(
                    "Fetching historical data | coin_id=%s",
                    coin_id,
                )

                historical_data = self.client.get_coin_market_chart(
                    coin_id=coin_id,
                    vs_currency="usd",
                    days=days,
                )

                file_path = self.storage.write_json(
                    dataset="historical",
                    payload=historical_data,
                    endpoint=f"coins/{coin_id}/market_chart",
                    run_id=run_id,
                    coin_id=coin_id,
                    ingestion_timestamp=ingestion_timestamp,
                )

                successful.append(
                    {
                        "coin_id": coin_id,
                        "file_path": file_path,
                    }
                )

                logger.info(
                    "Historical ingestion completed | coin_id=%s",
                    coin_id,
                )

            except Exception as error:
                failed.append(
                    {
                        "coin_id": coin_id,
                        "error": str(error),
                    }
                )

                logger.exception(
                    "Historical ingestion failed | coin_id=%s",
                    coin_id,
                )

        result = {
            "run_id": run_id,
            "ingestion_timestamp": ingestion_timestamp.isoformat(),
            "days": days,
            "total_coins": len(coin_ids),
            "successful_count": len(successful),
            "failed_count": len(failed),
            "successful": successful,
            "failed": failed,
        }

        logger.info(
            "Historical ingestion finished | run_id=%s | " "successful=%s | failed=%s",
            run_id,
            len(successful),
            len(failed),
        )

        return result
