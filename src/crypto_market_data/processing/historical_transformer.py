
import json
import logging
import math
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)


class HistoricalTransformer:
    """Transform CoinGecko historical Bronze JSON into Silver Parquet."""

    def __init__(self, silver_base_path=None):
        if silver_base_path is None:
            from crypto_market_data.common.config import PROJECT_ROOT

            silver_base_path = (
                PROJECT_ROOT / "data" / "silver" / "coingecko"
            )

        self.silver_base_path = Path(silver_base_path)

    @staticmethod
    def _validate_metadata(metadata):
        """Validate required Bronze metadata and parse ingestion timestamp."""

        if not isinstance(metadata, dict):
            raise ValueError("Metadata must be a dictionary")

        required_fields = [
            "coin_id",
            "run_id",
            "ingestion_timestamp",
        ]

        for field in required_fields:
            value = metadata.get(field)

            if not isinstance(value, str) or not value.strip():
                raise ValueError(
                    f"Missing or invalid metadata field: {field}"
                )

        try:
            ingested_at = datetime.fromisoformat(
                metadata["ingestion_timestamp"]
            )
        except ValueError as exc:
            raise ValueError(
                "Invalid ingestion_timestamp"
            ) from exc

        if ingested_at.tzinfo is None:
            raise ValueError(
                "ingestion_timestamp must be timezone-aware"
            )

        return ingested_at.astimezone(timezone.utc)

    @staticmethod
    def _validate_timestamp(timestamp, field_name):
        """Validate Unix timestamp in milliseconds."""

        if (
            isinstance(timestamp, bool)
            or not isinstance(timestamp, (int, float))
            or not math.isfinite(timestamp)
            or not float(timestamp).is_integer()
        ):
            raise ValueError(
                f"Invalid Unix timestamp in {field_name}: {timestamp}"
            )

        if timestamp <= 0:
            raise ValueError(
                f"Timestamp must be positive in {field_name}: {timestamp}"
            )

        try:
            datetime.fromtimestamp(
                timestamp / 1000,
                tz=timezone.utc
            )
        except (OverflowError, OSError, ValueError) as exc:
            raise ValueError(
                f"Timestamp outside supported range in {field_name}: {timestamp}"
            ) from exc

    @staticmethod
    def _validate_numeric_value(value, field_name):
        """Reject non-numeric and non-finite observations."""

        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
        ):
            raise ValueError(
                f"Invalid numeric value in {field_name}: {value}"
            )

    @staticmethod
    def _build_observation_map(observations, field_name):
        """Convert [timestamp, value] observations into a timestamp map."""

        if not isinstance(observations, list):
            raise ValueError(f"{field_name} must be a list")

        if not observations:
            raise ValueError(f"{field_name} cannot be empty")

        result = {}

        for observation in observations:
            if not isinstance(observation, list) or len(observation) != 2:
                raise ValueError(
                    f"Invalid observation in {field_name}: {observation}"
                )

            timestamp, value = observation

            HistoricalTransformer._validate_timestamp(
                timestamp, field_name
            )

            HistoricalTransformer._validate_numeric_value(
                value, field_name
            )

            if timestamp in result:
                raise ValueError(
                    f"Duplicate timestamp in {field_name}: {timestamp}"
                )

            result[timestamp] = float(value)

        return result

    def transform_file(self, bronze_file_path):
        """Transform one Bronze historical file into a Silver Parquet file."""

        bronze_file_path = Path(bronze_file_path)

        if not bronze_file_path.is_file():
            raise FileNotFoundError(
                f"Bronze file not found: {bronze_file_path}"
            )

        with bronze_file_path.open("r", encoding="utf-8") as file:
            envelope = json.load(file)

        if not isinstance(envelope, dict):
            raise ValueError("Bronze envelope must be a dictionary")

        metadata = envelope.get("metadata")
        data = envelope.get("data")

        ingested_at = self._validate_metadata(metadata)

        if not isinstance(data, dict):
            raise ValueError("Bronze data must be a dictionary")

        required_arrays = [
            "prices",
            "market_caps",
            "total_volumes",
        ]

        for field in required_arrays:
            if field not in data:
                raise ValueError(
                    f"Missing required historical array: {field}"
                )

        coin_id = metadata["coin_id"]
        run_id = metadata["run_id"]

        prices = self._build_observation_map(
            data["prices"], "prices"
        )

        market_caps = self._build_observation_map(
            data["market_caps"], "market_caps"
        )

        total_volumes = self._build_observation_map(
            data["total_volumes"], "total_volumes"
        )

        if not (
            prices.keys()
            == market_caps.keys()
            == total_volumes.keys()
        ):
            raise ValueError(
                f"Timestamp mismatch for coin {coin_id}"
            )

        rows = []

        for timestamp in sorted(prices):
            observed_at = datetime.fromtimestamp(
                timestamp / 1000,
                tz=timezone.utc
            )

            rows.append({
                "coin_id": coin_id,
                "observed_at": observed_at,
                "observation_date": observed_at.date(),
                "price_usd": prices[timestamp],
                "market_cap_usd": market_caps[timestamp],
                "total_volume_usd": total_volumes[timestamp],
                "ingestion_run_id": run_id,
                "ingested_at": ingested_at,
            })

        schema = pa.schema([
            pa.field("coin_id", pa.string(), nullable=False),
            pa.field(
                "observed_at",
                pa.timestamp("ms", tz="UTC"),
                nullable=False
            ),
            pa.field(
                "observation_date",
                pa.date32(),
                nullable=False
            ),
            pa.field("price_usd", pa.float64()),
            pa.field("market_cap_usd", pa.float64()),
            pa.field("total_volume_usd", pa.float64()),
            pa.field("ingestion_run_id", pa.string(), nullable=False),
            pa.field(
                "ingested_at",
                pa.timestamp("us", tz="UTC"),
                nullable=False
            ),
        ])

        table = pa.Table.from_pylist(rows, schema=schema)

        output_directory = (
            self.silver_base_path / f"coin_id={coin_id}"
        )

        output_directory.mkdir(
            parents=True,
            exist_ok=True
        )

        output_path = (
            output_directory / f"historical_{run_id}.parquet"
        )

        pq.write_table(
            table,
            output_path,
            compression="snappy"
        )

        # Read-back verification
        written_table = pq.read_table(output_path)

        if written_table.num_rows != table.num_rows:
            raise ValueError(
                "Parquet read-back row count does not match source table"
            )

        if not written_table.schema.equals(
            table.schema,
            check_metadata=False
        ):
            raise ValueError(
                "Parquet read-back schema does not match source table"
            )

        logger.info(
            "Historical transformation completed | "
            "coin_id=%s | rows=%s | output=%s",
            coin_id,
            table.num_rows,
            output_path
        )

        return output_path
