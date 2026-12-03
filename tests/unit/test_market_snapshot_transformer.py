import json
from datetime import timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from crypto_market_data.processing.market_snapshot_transformer import (
    MARKET_SNAPSHOT_SCHEMA,
    MarketSnapshotTransformer,
)


@pytest.fixture
def valid_record():
    return {
        "id": "bitcoin",
        "symbol": "btc",
        "name": "Bitcoin",
        "image": "https://example.com/bitcoin.png",
        "current_price": 60505,
        "market_cap": 1217243399209,
        "market_cap_rank": 1,
        "fully_diluted_valuation": 1217343414659,
        "total_volume": 33890641956,
        "high_24h": 60555,
        "low_24h": 57848,
        "price_change_24h": 91.59,
        "price_change_percentage_24h": 0.14859,
        "market_cap_change_24h": 1842579863,
        "market_cap_change_percentage_24h": 0.1516,
        "circulating_supply": 20117925.0,
        "total_supply": 20119578.0,
        "max_supply": 21000000.0,
        "ath": 126080,
        "ath_change_percentage": -52.01026,
        "ath_date": "2025-10-06T10:57:42.000Z",
        "atl": 67.81,
        "atl_change_percentage": 89129.18036,
        "atl_date": "2013-07-05T16:00:00.000Z",
        "roi": None,
        "last_updated": "2026-12-01T05:04:55.000Z",
    }


@pytest.fixture
def bronze_file(tmp_path, valid_record):
    envelope = {
        "metadata": {
            "source": "coingecko",
            "endpoint": "coins/markets",
            "dataset": "market_snapshots",
            "coin_id": None,
            "run_id": "test_run_001",
            "ingestion_timestamp": "2026-12-01T05:07:02.262213+00:00",
            "schema_version": "1.0",
        },
        "data": [valid_record],
    }

    path = tmp_path / "market_snapshot.json"
    path.write_text(json.dumps(envelope), encoding="utf-8")
    return path


def write_bronze_file(tmp_path, envelope):
    path = tmp_path / "market_snapshot.json"
    path.write_text(json.dumps(envelope), encoding="utf-8")
    return path


def read_envelope(bronze_file):
    return json.loads(bronze_file.read_text(encoding="utf-8"))


def test_transform_creates_parquet_file(bronze_file, tmp_path):
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    output_path = transformer.transform_file(bronze_file)

    assert output_path.exists()
    assert output_path.suffix == ".parquet"


def test_transform_preserves_row_count_and_schema(bronze_file, tmp_path):
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    output_path = transformer.transform_file(bronze_file)
    table = pq.read_table(output_path)

    assert table.num_rows == 1
    assert table.schema.equals(MARKET_SNAPSHOT_SCHEMA)


def test_transform_preserves_source_values(bronze_file, tmp_path):
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    output_path = transformer.transform_file(bronze_file)
    row = pq.read_table(output_path).to_pylist()[0]

    assert row["coin_id"] == "bitcoin"
    assert row["symbol"] == "btc"
    assert row["current_price_usd"] == 60505.0
    assert row["market_cap_usd"] == 1217243399209.0
    assert row["market_cap_rank"] == 1


def test_transform_preserves_null_values(bronze_file, tmp_path):
    envelope = read_envelope(bronze_file)
    envelope["data"][0]["max_supply"] = None
    envelope["data"][0]["price_change_24h"] = None

    path = write_bronze_file(tmp_path, envelope)
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    output_path = transformer.transform_file(path)
    row = pq.read_table(output_path).to_pylist()[0]

    assert row["max_supply"] is None
    assert row["price_change_24h_usd"] is None


def test_transform_flattens_roi(bronze_file, tmp_path):
    envelope = read_envelope(bronze_file)
    envelope["data"][0]["roi"] = {
        "times": 43.3,
        "currency": "btc",
        "percentage": 4330.0,
    }

    path = write_bronze_file(tmp_path, envelope)
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    output_path = transformer.transform_file(path)
    row = pq.read_table(output_path).to_pylist()[0]

    assert row["roi_times"] == 43.3
    assert row["roi_currency"] == "btc"
    assert row["roi_percentage"] == 4330.0


def test_transform_preserves_null_roi(bronze_file, tmp_path):
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    output_path = transformer.transform_file(bronze_file)
    row = pq.read_table(output_path).to_pylist()[0]

    assert row["roi_times"] is None
    assert row["roi_currency"] is None
    assert row["roi_percentage"] is None


def test_transform_normalizes_timestamps_to_utc(bronze_file, tmp_path):
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    output_path = transformer.transform_file(bronze_file)
    row = pq.read_table(output_path).to_pylist()[0]

    assert row["ath_date"].tzinfo is not None
    assert row["ath_date"].utcoffset().total_seconds() == 0
    assert row["last_updated"].tzinfo is not None
    assert row["last_updated"].utcoffset().total_seconds() == 0
    assert row["ingested_at"].tzinfo is not None
    assert row["ingested_at"].utcoffset().total_seconds() == 0


def test_transform_rejects_duplicate_coin_ids(bronze_file, tmp_path):
    envelope = read_envelope(bronze_file)
    envelope["data"].append(envelope["data"][0])

    path = write_bronze_file(tmp_path, envelope)
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="Duplicate coin IDs"):
        transformer.transform_file(path)


def test_transform_rejects_missing_file(tmp_path):
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    with pytest.raises(FileNotFoundError):
        transformer.transform_file(tmp_path / "missing.json")


def test_transform_rejects_invalid_dataset(bronze_file, tmp_path):
    envelope = read_envelope(bronze_file)
    envelope["metadata"]["dataset"] = "historical"

    path = write_bronze_file(tmp_path, envelope)
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="Unexpected Bronze dataset"):
        transformer.transform_file(path)


def test_transform_rejects_naive_timestamp(bronze_file, tmp_path):
    envelope = read_envelope(bronze_file)
    envelope["data"][0]["last_updated"] = "2026-12-01T05:04:55"

    path = write_bronze_file(tmp_path, envelope)
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="timezone"):
        transformer.transform_file(path)


@pytest.mark.parametrize(
    "invalid_value", [float("nan"), float("inf"), float("-inf"), "invalid", True]
)
def test_transform_rejects_invalid_numeric_values(bronze_file, tmp_path, invalid_value):
    envelope = read_envelope(bronze_file)
    envelope["data"][0]["current_price"] = invalid_value

    path = write_bronze_file(tmp_path, envelope)
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="current_price"):
        transformer.transform_file(path)


def test_transform_rejects_invalid_roi(bronze_file, tmp_path):
    envelope = read_envelope(bronze_file)
    envelope["data"][0]["roi"] = "invalid"

    path = write_bronze_file(tmp_path, envelope)
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="roi must be an object or null"):
        transformer.transform_file(path)


def test_transform_rejects_invalid_rank(bronze_file, tmp_path):
    envelope = read_envelope(bronze_file)
    envelope["data"][0]["market_cap_rank"] = 0

    path = write_bronze_file(tmp_path, envelope)
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="positive integer"):
        transformer.transform_file(path)


def test_transform_rejects_empty_data(bronze_file, tmp_path):
    envelope = read_envelope(bronze_file)
    envelope["data"] = []

    path = write_bronze_file(tmp_path, envelope)
    transformer = MarketSnapshotTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="non-empty list"):
        transformer.transform_file(path)

