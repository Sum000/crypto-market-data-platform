import json
import math
from datetime import datetime, timezone

import pyarrow.parquet as pq
import pytest

from crypto_market_data.processing.historical_transformer import (
    HistoricalTransformer,
)


@pytest.fixture
def valid_bronze_data():
    """Return a valid synthetic CoinGecko historical Bronze envelope."""

    return {
        "metadata": {
            "source": "coingecko",
            "endpoint": "coins/bitcoin/market_chart",
            "dataset": "historical",
            "coin_id": "bitcoin",
            "run_id": "test_run_001",
            "ingestion_timestamp": "2026-12-01T05:50:46.336173+00:00",
            "schema_version": "1.0",
        },
        "data": {
            "prices": [
                [1764633600000, 90000.0],
                [1764720000000, 91000.0],
            ],
            "market_caps": [
                [1764633600000, 1800000000000.0],
                [1764720000000, 1820000000000.0],
            ],
            "total_volumes": [
                [1764633600000, 30000000000.0],
                [1764720000000, 32000000000.0],
            ],
        },
    }


@pytest.fixture
def bronze_file(tmp_path, valid_bronze_data):
    """Write synthetic Bronze data to a temporary JSON file."""

    file_path = tmp_path / "historical_test.json"

    file_path.write_text(
        json.dumps(valid_bronze_data),
        encoding="utf-8",
    )

    return file_path


@pytest.fixture
def transformer(tmp_path):
    """Create transformer with isolated temporary Silver storage."""

    return HistoricalTransformer(silver_base_path=tmp_path / "silver")


def write_bronze_file(tmp_path, data):
    """Helper to write test data into a temporary Bronze file."""

    file_path = tmp_path / "historical_test.json"

    file_path.write_text(
        json.dumps(data),
        encoding="utf-8",
    )

    return file_path


def test_transform_valid_bronze_file(transformer, bronze_file):
    output_path = transformer.transform_file(bronze_file)

    assert output_path.exists()
    assert output_path.suffix == ".parquet"


def test_parquet_row_count_and_schema(transformer, bronze_file):
    output_path = transformer.transform_file(bronze_file)

    table = pq.read_table(output_path)

    assert table.num_rows == 2

    expected_columns = [
        "coin_id",
        "observed_at",
        "observation_date",
        "price_usd",
        "market_cap_usd",
        "total_volume_usd",
        "ingestion_run_id",
        "ingested_at",
    ]

    assert table.column_names == expected_columns


def test_parquet_values_are_preserved(transformer, bronze_file):
    output_path = transformer.transform_file(bronze_file)

    table = pq.read_table(output_path)
    rows = table.to_pylist()

    assert rows[0]["coin_id"] == "bitcoin"
    assert rows[0]["price_usd"] == 90000.0
    assert rows[0]["market_cap_usd"] == 1800000000000.0
    assert rows[0]["total_volume_usd"] == 30000000000.0
    assert rows[0]["ingestion_run_id"] == "test_run_001"


def test_observed_at_is_utc(transformer, bronze_file):
    output_path = transformer.transform_file(bronze_file)

    table = pq.read_table(output_path)
    rows = table.to_pylist()

    assert rows[0]["observed_at"].utcoffset().total_seconds() == 0


def test_missing_bronze_file(transformer, tmp_path):
    missing_file = tmp_path / "missing.json"

    with pytest.raises(FileNotFoundError):
        transformer.transform_file(missing_file)


def test_invalid_metadata(transformer, tmp_path, valid_bronze_data):
    valid_bronze_data["metadata"]["coin_id"] = ""

    file_path = write_bronze_file(tmp_path, valid_bronze_data)

    with pytest.raises(ValueError, match="coin_id"):
        transformer.transform_file(file_path)


def test_invalid_ingestion_timestamp(transformer, tmp_path, valid_bronze_data):
    valid_bronze_data["metadata"]["ingestion_timestamp"] = "invalid"

    file_path = write_bronze_file(tmp_path, valid_bronze_data)

    with pytest.raises(ValueError, match="ingestion_timestamp"):
        transformer.transform_file(file_path)


def test_naive_ingestion_timestamp(transformer, tmp_path, valid_bronze_data):
    valid_bronze_data["metadata"]["ingestion_timestamp"] = "2026-12-01T05:50:46"

    file_path = write_bronze_file(tmp_path, valid_bronze_data)

    with pytest.raises(ValueError, match="timezone-aware"):
        transformer.transform_file(file_path)


def test_missing_historical_array(transformer, tmp_path, valid_bronze_data):
    del valid_bronze_data["data"]["prices"]

    file_path = write_bronze_file(tmp_path, valid_bronze_data)

    with pytest.raises(ValueError, match="Missing required"):
        transformer.transform_file(file_path)


def test_mismatched_timestamps(transformer, tmp_path, valid_bronze_data):
    valid_bronze_data["data"]["market_caps"][1][0] = 1764806400000

    file_path = write_bronze_file(tmp_path, valid_bronze_data)

    with pytest.raises(ValueError, match="Timestamp mismatch"):
        transformer.transform_file(file_path)


def test_duplicate_timestamp(transformer, tmp_path, valid_bronze_data):
    valid_bronze_data["data"]["prices"][1][0] = 1764633600000

    file_path = write_bronze_file(tmp_path, valid_bronze_data)

    with pytest.raises(ValueError, match="Duplicate timestamp"):
        transformer.transform_file(file_path)


@pytest.mark.parametrize(
    "invalid_value",
    [float("nan"), float("inf"), float("-inf"), "invalid", True],
)
def test_invalid_numeric_values(
    transformer, tmp_path, valid_bronze_data, invalid_value
):
    valid_bronze_data["data"]["prices"][0][1] = invalid_value

    file_path = write_bronze_file(tmp_path, valid_bronze_data)

    with pytest.raises(ValueError, match="Invalid numeric value"):
        transformer.transform_file(file_path)


@pytest.mark.parametrize(
    "invalid_timestamp",
    [0, -1, float("nan"), float("inf"), 1764633600000.5, True, "invalid"],
)
def test_invalid_timestamps(
    transformer, tmp_path, valid_bronze_data, invalid_timestamp
):
    valid_bronze_data["data"]["prices"][0][0] = invalid_timestamp

    file_path = write_bronze_file(tmp_path, valid_bronze_data)

    with pytest.raises(
        ValueError, match="Invalid Unix timestamp|Timestamp must be positive"
    ):
        transformer.transform_file(file_path)


def test_empty_historical_array(transformer, tmp_path, valid_bronze_data):
    valid_bronze_data["data"]["prices"] = []

    file_path = write_bronze_file(tmp_path, valid_bronze_data)

    with pytest.raises(ValueError, match="cannot be empty"):
        transformer.transform_file(file_path)
