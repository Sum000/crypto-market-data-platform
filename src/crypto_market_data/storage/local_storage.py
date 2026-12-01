import json
import logging
import re
import uuid

from datetime import datetime, timezone
from pathlib import Path

from crypto_market_data.common.config import PROJECT_ROOT

logger = logging.getLogger(__name__)


class LocalBronzeStorage:
    """Persist raw CoinGecko API responses in the local Bronze layer."""

    SUPPORTED_DATASETS = {
        "market_snapshots": "market_snapshot",
        "global_market": "global_market",
        "historical": "market_chart",
    }

    def __init__(self, base_path=None):
        self.base_path = (
            Path(base_path)
            if base_path
            else PROJECT_ROOT / "data" / "bronze" / "coingecko"
        )

    @staticmethod
    def generate_run_id():
        """Generate a unique identifier for a pipeline execution."""
        return uuid.uuid4().hex

    def _build_file_path(
        self,
        dataset,
        ingestion_date,
        run_id,
        coin_id=None,
    ):
        """Build the Bronze file path for a dataset."""

        if dataset not in self.SUPPORTED_DATASETS:
            raise ValueError(f"Unsupported dataset: {dataset}")

        if not re.fullmatch(r"[a-zA-Z0-9_-]+", run_id):
            raise ValueError("run_id contains invalid characters")

        directory = self.base_path / dataset

        if dataset == "historical":
            if not coin_id:
                raise ValueError("coin_id is required for historical data")

            if not re.fullmatch(r"[a-zA-Z0-9_-]+", coin_id):
                raise ValueError("coin_id contains invalid characters")

            directory = directory / f"coin_id={coin_id}"

        elif coin_id is not None:
            raise ValueError("coin_id should only be provided for historical data")

        directory = directory / f"ingestion_date={ingestion_date}"

        filename = f"{self.SUPPORTED_DATASETS[dataset]}_{run_id}.json"

        return directory / filename

    def write_json(
        self,
        dataset,
        payload,
        endpoint,
        run_id=None,
        coin_id=None,
        ingestion_timestamp=None,
    ):
        """
        Save an original API response with ingestion metadata.

        Args:
            dataset: Bronze dataset name.
            payload: Original API response.
            endpoint: CoinGecko API endpoint.
            run_id: Identifier shared by a pipeline execution.
            coin_id: Cryptocurrency ID for historical data.
            ingestion_timestamp: Optional timezone-aware datetime.

        Returns:
            Path to the saved JSON file.
        """

        if not isinstance(payload, (dict, list)):
            raise TypeError("payload must be a dictionary or list")

        if not endpoint or not isinstance(endpoint, str):
            raise ValueError("endpoint must be a non-empty string")

        if ingestion_timestamp is None:
            ingestion_timestamp = datetime.now(timezone.utc)

        if (
            ingestion_timestamp.tzinfo is None
            or ingestion_timestamp.utcoffset() is None
        ):
            raise ValueError("ingestion_timestamp must be timezone-aware")

        ingestion_timestamp = ingestion_timestamp.astimezone(timezone.utc)

        if run_id is None:
            run_id = self.generate_run_id()

        ingestion_date = ingestion_timestamp.strftime("%Y-%m-%d")

        file_path = self._build_file_path(
            dataset=dataset,
            ingestion_date=ingestion_date,
            run_id=run_id,
            coin_id=coin_id,
        )

        if file_path.exists():
            raise FileExistsError(f"Bronze file already exists: {file_path}")

        envelope = {
            "metadata": {
                "source": "coingecko",
                "endpoint": endpoint,
                "dataset": dataset,
                "coin_id": coin_id,
                "run_id": run_id,
                "ingestion_timestamp": ingestion_timestamp.isoformat(),
                "schema_version": "1.0",
            },
            "data": payload,
        }

        file_path.parent.mkdir(parents=True, exist_ok=True)

        temp_path = file_path.with_name(f".{file_path.stem}_{uuid.uuid4().hex}.tmp")

        try:
            with temp_path.open("w", encoding="utf-8") as file:
                json.dump(
                    envelope,
                    file,
                    indent=2,
                    ensure_ascii=False,
                )

            # Atomic replacement within the same filesystem.
            temp_path.replace(file_path)

        except Exception:
            temp_path.unlink(missing_ok=True)
            raise

        logger.info(
            "Bronze data saved | dataset=%s | run_id=%s | path=%s",
            dataset,
            run_id,
            file_path,
        )

        return file_path
