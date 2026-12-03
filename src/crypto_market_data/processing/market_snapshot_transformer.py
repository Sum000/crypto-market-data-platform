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


MARKET_SNAPSHOT_SCHEMA = pa.schema(
    [
        pa.field("coin_id", pa.string(), nullable=False),
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("name", pa.string(), nullable=False),
        pa.field("image_url", pa.string()),
        pa.field("current_price_usd", pa.float64()),
        pa.field("market_cap_usd", pa.float64()),
        pa.field("market_cap_rank", pa.int64()),
        pa.field("fully_diluted_valuation_usd", pa.float64()),
        pa.field("total_volume_usd", pa.float64()),
        pa.field("high_24h_usd", pa.float64()),
        pa.field("low_24h_usd", pa.float64()),
        pa.field("price_change_24h_usd", pa.float64()),
        pa.field("price_change_percentage_24h", pa.float64()),
        pa.field("market_cap_change_24h_usd", pa.float64()),
        pa.field("market_cap_change_percentage_24h", pa.float64()),
        pa.field("circulating_supply", pa.float64()),
        pa.field("total_supply", pa.float64()),
        pa.field("max_supply", pa.float64()),
        pa.field("ath_usd", pa.float64()),
        pa.field("ath_change_percentage", pa.float64()),
        pa.field("ath_date", pa.timestamp("us", tz="UTC")),
        pa.field("atl_usd", pa.float64()),
        pa.field("atl_change_percentage", pa.float64()),
        pa.field("atl_date", pa.timestamp("us", tz="UTC")),
        pa.field("roi_times", pa.float64()),
        pa.field("roi_currency", pa.string()),
        pa.field("roi_percentage", pa.float64()),
        pa.field("last_updated", pa.timestamp("us", tz="UTC")),
        pa.field("ingestion_run_id", pa.string(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


NUMERIC_FIELD_MAPPING = {
    "current_price": "current_price_usd",
    "market_cap": "market_cap_usd",
    "fully_diluted_valuation": "fully_diluted_valuation_usd",
    "total_volume": "total_volume_usd",
    "high_24h": "high_24h_usd",
    "low_24h": "low_24h_usd",
    "price_change_24h": "price_change_24h_usd",
    "price_change_percentage_24h": "price_change_percentage_24h",
    "market_cap_change_24h": "market_cap_change_24h_usd",
    "market_cap_change_percentage_24h": "market_cap_change_percentage_24h",
    "circulating_supply": "circulating_supply",
    "total_supply": "total_supply",
    "max_supply": "max_supply",
    "ath": "ath_usd",
    "ath_change_percentage": "ath_change_percentage",
    "atl": "atl_usd",
    "atl_change_percentage": "atl_change_percentage",
}

REQUIRED_STRING_FIELDS = ("id", "symbol", "name")
REQUIRED_NUMERIC_FIELDS = ("market_cap_rank",)
REQUIRED_TIMESTAMP_FIELDS = ("ath_date", "atl_date", "last_updated")


class MarketSnapshotTransformer:
    """Transform CoinGecko market snapshot Bronze JSON into Silver Parquet."""

    def __init__(self, silver_base_path=None):
        self.silver_base_path = Path(
            silver_base_path
            if silver_base_path is not None
            else PROJECT_ROOT / "data" / "silver" / "coingecko" / "market_snapshots"
        )

    @staticmethod
    def _parse_timestamp(value, field_name):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field_name} must be a non-empty timestamp string")

        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"{field_name} contains an invalid timestamp") from exc

        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError(f"{field_name} must include timezone information")

        return parsed.astimezone(timezone.utc)

    @staticmethod
    def _validate_string(value, field_name):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field_name} must be a non-empty string")
        return value.strip()

    @staticmethod
    def _validate_numeric(value, field_name, nullable=True):
        if value is None:
            if nullable:
                return None
            raise ValueError(f"{field_name} cannot be null")

        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{field_name} must be numeric")

        if not math.isfinite(value):
            raise ValueError(f"{field_name} must be finite")

        return float(value)

    @staticmethod
    def _validate_rank(value):
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ValueError("market_cap_rank must be a positive integer")
        return value

    @staticmethod
    def _validate_run_id(run_id):
        if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
            raise ValueError("run_id contains invalid characters")
        return run_id

    def _transform_record(self, record, run_id, ingested_at):
        if not isinstance(record, dict):
            raise ValueError("Each market snapshot record must be an object")

        row = {
            "coin_id": self._validate_string(record.get("id"), "id"),
            "symbol": self._validate_string(record.get("symbol"), "symbol"),
            "name": self._validate_string(record.get("name"), "name"),
            "image_url": record.get("image"),
            "market_cap_rank": self._validate_rank(record.get("market_cap_rank")),
            "ath_date": self._parse_timestamp(record.get("ath_date"), "ath_date"),
            "atl_date": self._parse_timestamp(record.get("atl_date"), "atl_date"),
            "last_updated": self._parse_timestamp(
                record.get("last_updated"), "last_updated"
            ),
            "ingestion_run_id": run_id,
            "ingested_at": ingested_at,
        }

        image_url = row["image_url"]
        if image_url is not None and not isinstance(image_url, str):
            raise ValueError("image must be a string or null")

        for source_field, target_field in NUMERIC_FIELD_MAPPING.items():
            row[target_field] = self._validate_numeric(
                record.get(source_field), source_field
            )

        roi = record.get("roi")
        if roi is None:
            row["roi_times"] = None
            row["roi_currency"] = None
            row["roi_percentage"] = None
        else:
            if not isinstance(roi, dict):
                raise ValueError("roi must be an object or null")

            row["roi_times"] = self._validate_numeric(
                roi.get("times"), "roi.times", nullable=False
            )
            row["roi_currency"] = self._validate_string(
                roi.get("currency"), "roi.currency"
            )
            row["roi_percentage"] = self._validate_numeric(
                roi.get("percentage"), "roi.percentage", nullable=False
            )

        return row

    def transform_file(self, bronze_file_path):
        bronze_file_path = Path(bronze_file_path)

        if not bronze_file_path.is_file():
            raise FileNotFoundError(f"Bronze file not found: {bronze_file_path}")

        with bronze_file_path.open("r", encoding="utf-8") as file:
            envelope = json.load(file)

        if not isinstance(envelope, dict):
            raise ValueError("Bronze envelope must be a JSON object")

        metadata = envelope.get("metadata")
        records = envelope.get("data")

        if not isinstance(metadata, dict):
            raise ValueError("Bronze metadata must be an object")

        if metadata.get("source") != "coingecko":
            raise ValueError("Unexpected Bronze source")

        if metadata.get("dataset") != "market_snapshots":
            raise ValueError("Unexpected Bronze dataset")

        if not isinstance(records, list) or not records:
            raise ValueError("Bronze data must be a non-empty list")

        run_id = self._validate_run_id(metadata.get("run_id"))
        ingested_at = self._parse_timestamp(
            metadata.get("ingestion_timestamp"), "ingestion_timestamp"
        )

        rows = [
            self._transform_record(record, run_id, ingested_at) for record in records
        ]

        coin_ids = [row["coin_id"] for row in rows]
        if len(coin_ids) != len(set(coin_ids)):
            raise ValueError("Duplicate coin IDs found in market snapshot")

        table = pa.Table.from_pylist(rows, schema=MARKET_SNAPSHOT_SCHEMA)

        ingestion_date = ingested_at.strftime("%Y-%m-%d")
        output_directory = self.silver_base_path / f"ingestion_date={ingestion_date}"
        output_directory.mkdir(parents=True, exist_ok=True)

        output_path = output_directory / f"market_snapshot_{run_id}.parquet"
        temporary_path = output_path.with_suffix(".parquet.tmp")

        try:
            pq.write_table(table, temporary_path, compression="snappy")

            verification_table = pq.read_table(temporary_path)
            if verification_table.num_rows != len(rows):
                raise RuntimeError("Parquet row-count verification failed")

            if not verification_table.schema.equals(MARKET_SNAPSHOT_SCHEMA):
                raise RuntimeError("Parquet schema verification failed")

            temporary_path.replace(output_path)

        except Exception:
            if temporary_path.exists():
                temporary_path.unlink()
            raise

        logger.info(
            "Market snapshot transformation completed: %s rows written to %s",
            len(rows),
            output_path,
        )

        return output_path
