import json
from datetime import datetime, timezone

import pytest

from crypto_market_data.storage.local_storage import LocalBronzeStorage


@pytest.fixture
def storage(tmp_path):
    """Create an isolated Bronze storage instance for each test."""
    return LocalBronzeStorage(base_path=tmp_path)


@pytest.fixture
def ingestion_timestamp():
    return datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc)


def test_successful_json_persistence(
    storage,
    ingestion_timestamp,
):
    payload = {
        "bitcoin": {
            "price": 90000,
            "symbol": "btc",
        }
    }

    file_path = storage.write_json(
        dataset="market_snapshots",
        payload=payload,
        endpoint="coins/markets",
        run_id="test-run-001",
        ingestion_timestamp=ingestion_timestamp,
    )

    assert file_path.exists()

    with file_path.open(encoding="utf-8") as file:
        result = json.load(file)

    assert result["data"] == payload


def test_metadata_is_saved_correctly(
    storage,
    ingestion_timestamp,
):
    payload = [{"id": "bitcoin"}]

    file_path = storage.write_json(
        dataset="market_snapshots",
        payload=payload,
        endpoint="coins/markets",
        run_id="test-run-002",
        ingestion_timestamp=ingestion_timestamp,
    )

    with file_path.open(encoding="utf-8") as file:
        result = json.load(file)

    metadata = result["metadata"]

    assert metadata["source"] == "coingecko"
    assert metadata["endpoint"] == "coins/markets"
    assert metadata["dataset"] == "market_snapshots"
    assert metadata["run_id"] == "test-run-002"
    assert metadata["schema_version"] == "1.0"
    assert metadata["ingestion_timestamp"] == ingestion_timestamp.isoformat()


def test_historical_data_uses_coin_id_partition(
    storage,
    ingestion_timestamp,
):
    file_path = storage.write_json(
        dataset="historical",
        payload={"prices": []},
        endpoint="coins/bitcoin/market_chart",
        run_id="test-run-003",
        coin_id="bitcoin",
        ingestion_timestamp=ingestion_timestamp,
    )

    assert "coin_id=bitcoin" in str(file_path)
    assert "ingestion_date=2026-12-01" in str(file_path)
    assert file_path.name == "market_chart_test-run-003.json"


def test_unsupported_dataset_raises_error(
    storage,
    ingestion_timestamp,
):
    with pytest.raises(ValueError, match="Unsupported dataset"):
        storage.write_json(
            dataset="unknown",
            payload={},
            endpoint="unknown",
            ingestion_timestamp=ingestion_timestamp,
        )


def test_historical_data_requires_coin_id(
    storage,
    ingestion_timestamp,
):
    with pytest.raises(ValueError, match="coin_id is required"):
        storage.write_json(
            dataset="historical",
            payload={},
            endpoint="coins/bitcoin/market_chart",
            ingestion_timestamp=ingestion_timestamp,
        )


def test_duplicate_file_is_not_overwritten(
    storage,
    ingestion_timestamp,
):
    first_payload = {"price": 90000}

    storage.write_json(
        dataset="market_snapshots",
        payload=first_payload,
        endpoint="coins/markets",
        run_id="duplicate-test",
        ingestion_timestamp=ingestion_timestamp,
    )

    with pytest.raises(FileExistsError):
        storage.write_json(
            dataset="market_snapshots",
            payload={"price": 95000},
            endpoint="coins/markets",
            run_id="duplicate-test",
            ingestion_timestamp=ingestion_timestamp,
        )


def test_naive_timestamp_is_rejected(storage):
    naive_timestamp = datetime(2026, 12, 1, 4, 30)

    with pytest.raises(
        ValueError,
        match="must be timezone-aware",
    ):
        storage.write_json(
            dataset="market_snapshots",
            payload={},
            endpoint="coins/markets",
            ingestion_timestamp=naive_timestamp,
        )


def test_payload_must_be_dictionary_or_list(
    storage,
    ingestion_timestamp,
):
    with pytest.raises(TypeError, match="payload must be"):
        storage.write_json(
            dataset="market_snapshots",
            payload="invalid payload",
            endpoint="coins/markets",
            ingestion_timestamp=ingestion_timestamp,
        )


def test_coin_id_is_rejected_for_non_historical_dataset(
    storage,
    ingestion_timestamp,
):
    with pytest.raises(
        ValueError,
        match="only be provided for historical data",
    ):
        storage.write_json(
            dataset="market_snapshots",
            payload={},
            endpoint="coins/markets",
            coin_id="bitcoin",
            ingestion_timestamp=ingestion_timestamp,
        )


def test_run_id_is_generated_when_not_provided(
    storage,
    ingestion_timestamp,
):
    file_path = storage.write_json(
        dataset="global_market",
        payload={"data": "example"},
        endpoint="global",
        ingestion_timestamp=ingestion_timestamp,
    )

    assert file_path.exists()
    assert file_path.name.startswith("global_market_")
