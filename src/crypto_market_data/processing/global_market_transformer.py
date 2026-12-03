import json
import logging
import math
import re
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from crypto_market_data.common.config import PROJECT_ROOT

logger = logging.getLogger(__name__)


GLOBAL_SNAPSHOT_SCHEMA = pa.schema(
    [
        pa.field("active_cryptocurrencies", pa.int64(), nullable=False),
        pa.field("upcoming_icos", pa.int64(), nullable=False),
        pa.field("ongoing_icos", pa.int64(), nullable=False),
        pa.field("ended_icos", pa.int64(), nullable=False),
        pa.field("markets", pa.int64(), nullable=False),
        pa.field("market_cap_change_percentage_24h_usd", pa.float64()),
        pa.field("volume_change_percentage_24h_usd", pa.float64()),
        pa.field("fear_and_greed_value", pa.int64()),
        pa.field("fear_and_greed_sentiment", pa.string()),
        pa.field("source_updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingestion_run_id", pa.string(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

GLOBAL_CURRENCY_METRICS_SCHEMA = pa.schema(
    [
        pa.field("metric_name", pa.string(), nullable=False),
        pa.field("currency", pa.string(), nullable=False),
        pa.field("value", pa.float64(), nullable=False),
        pa.field("ingestion_run_id", pa.string(), nullable=False),
        pa.field("source_updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

GLOBAL_MARKET_DOMINANCE_SCHEMA = pa.schema(
    [
        pa.field("asset", pa.string(), nullable=False),
        pa.field("market_cap_percentage", pa.float64(), nullable=False),
        pa.field("ingestion_run_id", pa.string(), nullable=False),
        pa.field("source_updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

INTEGER_FIELDS = (
    "active_cryptocurrencies",
    "upcoming_icos",
    "ongoing_icos",
    "ended_icos",
    "markets",
)


class GlobalMarketTransformer:
    """Transform CoinGecko global market Bronze JSON into Silver Parquet."""

    def __init__(self, silver_base_path=None):
        self.silver_base_path = Path(
            silver_base_path
            if silver_base_path is not None
            else PROJECT_ROOT / "data" / "silver" / "coingecko" / "global_market"
        )

    @staticmethod
    def _validate_run_id(run_id):
        if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
            raise ValueError("Invalid ingestion run ID")
        return run_id

    @staticmethod
    def _parse_ingestion_timestamp(value):
        if not isinstance(value, str) or not value.strip():
            raise ValueError("ingestion_timestamp must be a non-empty string")

        try:
            timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("Invalid ingestion_timestamp") from exc

        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError("ingestion_timestamp must include a timezone")

        return timestamp.astimezone(timezone.utc)

    @staticmethod
    def _parse_source_timestamp(value):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("updated_at must be a numeric Unix timestamp")

        if not math.isfinite(value) or value <= 0:
            raise ValueError("updated_at must be positive and finite")

        if not float(value).is_integer():
            raise ValueError("updated_at must be an integer timestamp")

        try:
            return datetime.fromtimestamp(value, tz=timezone.utc)
        except (ValueError, OverflowError, OSError) as exc:
            raise ValueError("updated_at is outside the supported range") from exc

    @staticmethod
    def _validate_integer(value, field_name):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"{field_name} must be a non-negative integer")
        return value

    @staticmethod
    def _validate_numeric(value, field_name):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{field_name} must be numeric")

        if not math.isfinite(value):
            raise ValueError(f"{field_name} must be finite")

        return float(value)

    @staticmethod
    def _validate_map(value, field_name):
        if not isinstance(value, dict) or not value:
            raise ValueError(f"{field_name} must be a non-empty object")

        for key in value:
            if not isinstance(key, str) or not key.strip():
                raise ValueError(f"{field_name} contains an invalid key")

        return value

    def transform_file(self, bronze_file_path):
        bronze_file_path = Path(bronze_file_path)

        if not bronze_file_path.is_file():
            raise FileNotFoundError(f"Bronze file not found: {bronze_file_path}")

        with bronze_file_path.open("r", encoding="utf-8") as file:
            envelope = json.load(file)

        if not isinstance(envelope, dict):
            raise ValueError("Bronze envelope must be an object")

        metadata = envelope.get("metadata")

        if not isinstance(metadata, dict):
            raise ValueError("Bronze metadata must be an object")

        if metadata.get("source") != "coingecko":
            raise ValueError("Unexpected Bronze source")

        if metadata.get("dataset") != "global_market":
            raise ValueError("Unexpected Bronze dataset")

        run_id = self._validate_run_id(metadata.get("run_id"))
        ingested_at = self._parse_ingestion_timestamp(
            metadata.get("ingestion_timestamp")
        )

        outer_data = envelope.get("data")
        if not isinstance(outer_data, dict):
            raise ValueError("Bronze data envelope must be an object")

        data = outer_data.get("data")
        if not isinstance(data, dict):
            raise ValueError("Global market data must be an object")

        # Validate scalar statistics.
        scalar_values = {
            field: self._validate_integer(data.get(field), field)
            for field in INTEGER_FIELDS
        }

        market_cap_change = self._validate_numeric(
            data.get("market_cap_change_percentage_24h_usd"),
            "market_cap_change_percentage_24h_usd",
        )

        volume_change = self._validate_numeric(
            data.get("volume_change_percentage_24h_usd"),
            "volume_change_percentage_24h_usd",
        )

        # Convert the source Unix timestamp from seconds to UTC.
        source_updated_at = self._parse_source_timestamp(data.get("updated_at"))

        # Validate and flatten the nested sentiment object.
        sentiment = data.get("fear_and_greed_index")

        if not isinstance(sentiment, dict):
            raise ValueError("fear_and_greed_index must be an object")

        sentiment_value = self._validate_integer(
            sentiment.get("value"), "fear_and_greed_index.value"
        )

        sentiment_label = sentiment.get("sentiment")
        if not isinstance(sentiment_label, str) or not sentiment_label.strip():
            raise ValueError(
                "fear_and_greed_index.sentiment must be a non-empty string"
            )

        snapshot_row = {
            **scalar_values,
            "market_cap_change_percentage_24h_usd": market_cap_change,
            "volume_change_percentage_24h_usd": volume_change,
            "fear_and_greed_value": sentiment_value,
            "fear_and_greed_sentiment": sentiment_label.strip(),
            "source_updated_at": source_updated_at,
            "ingestion_run_id": run_id,
            "ingested_at": ingested_at,
        }

        # Validate and flatten currency maps.
        market_cap_map = self._validate_map(
            data.get("total_market_cap"), "total_market_cap"
        )
        volume_map = self._validate_map(data.get("total_volume"), "total_volume")
        dominance_map = self._validate_map(
            data.get("market_cap_percentage"), "market_cap_percentage"
        )

        currency_rows = []

        for metric_name, currency_map in (
            ("total_market_cap", market_cap_map),
            ("total_volume", volume_map),
        ):
            for currency, value in currency_map.items():
                currency_rows.append(
                    {
                        "metric_name": metric_name,
                        "currency": currency,
                        "value": self._validate_numeric(
                            value, f"{metric_name}.{currency}"
                        ),
                        "ingestion_run_id": run_id,
                        "source_updated_at": source_updated_at,
                        "ingested_at": ingested_at,
                    }
                )

        dominance_rows = [
            {
                "asset": asset,
                "market_cap_percentage": self._validate_numeric(
                    value, f"market_cap_percentage.{asset}"
                ),
                "ingestion_run_id": run_id,
                "source_updated_at": source_updated_at,
                "ingested_at": ingested_at,
            }
            for asset, value in dominance_map.items()
        ]

        # Enforce unique keys within each output.
        currency_keys = [(row["metric_name"], row["currency"]) for row in currency_rows]
        if len(currency_keys) != len(set(currency_keys)):
            raise ValueError("Duplicate currency metric keys found")

        dominance_assets = [row["asset"] for row in dominance_rows]
        if len(dominance_assets) != len(set(dominance_assets)):
            raise ValueError("Duplicate dominance assets found")

        # Build typed Arrow tables.
        snapshot_table = pa.Table.from_pylist(
            [snapshot_row], schema=GLOBAL_SNAPSHOT_SCHEMA
        )
        currency_table = pa.Table.from_pylist(
            currency_rows, schema=GLOBAL_CURRENCY_METRICS_SCHEMA
        )
        dominance_table = pa.Table.from_pylist(
            dominance_rows, schema=GLOBAL_MARKET_DOMINANCE_SCHEMA
        )

        ingestion_date = ingested_at.strftime("%Y-%m-%d")

        datasets = {
            "snapshots": (
                snapshot_table,
                f"global_snapshot_{run_id}.parquet",
            ),
            "currency_metrics": (
                currency_table,
                f"global_currency_metrics_{run_id}.parquet",
            ),
            "market_dominance": (
                dominance_table,
                f"market_dominance_{run_id}.parquet",
            ),
        }

        output_paths = {}
        temporary_paths = []

        try:
            # Write temporary files and verify all outputs before publishing.
            for dataset_name, (table, filename) in datasets.items():
                output_directory = (
                    self.silver_base_path
                    / dataset_name
                    / f"ingestion_date={ingestion_date}"
                )
                output_directory.mkdir(parents=True, exist_ok=True)

                output_path = output_directory / filename
                temporary_path = output_path.with_suffix(".parquet.tmp")

                temporary_paths.append(temporary_path)

                pq.write_table(table, temporary_path, compression="snappy")

                verification_table = pq.read_table(temporary_path)

                if verification_table.num_rows != table.num_rows:
                    raise RuntimeError(f"{dataset_name} row-count verification failed")

                if not verification_table.schema.equals(table.schema):
                    raise RuntimeError(f"{dataset_name} schema verification failed")

                output_paths[dataset_name] = (
                    temporary_path,
                    output_path,
                )

            # Publish verified outputs.
            for temporary_path, output_path in output_paths.values():
                temporary_path.replace(output_path)

        except Exception:
            for temporary_path in temporary_paths:
                if temporary_path.exists():
                    temporary_path.unlink()
            raise

        result = {name: output_path for name, (_, output_path) in output_paths.items()}

        logger.info(
            "Global market transformation completed: "
            "1 snapshot row, %s currency rows, %s dominance rows",
            currency_table.num_rows,
            dominance_table.num_rows,
        )

        return result
