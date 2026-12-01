import json
from unittest.mock import MagicMock

import pytest

from crypto_market_data.ingestion.historical_ingestion import (
    HistoricalIngestion,
)
from crypto_market_data.storage.local_storage import LocalBronzeStorage


@pytest.fixture
def mock_client():
    client = MagicMock()

    def historical_response(coin_id, **kwargs):
        return {
            "prices": [[1733011200000, 90000]],
            "market_caps": [[1733011200000, 1800000000000]],
            "total_volumes": [[1733011200000, 30000000000]],
        }

    client.get_coin_market_chart.side_effect = historical_response

    return client


@pytest.fixture
def storage(tmp_path):
    return LocalBronzeStorage(base_path=tmp_path)


@pytest.fixture
def market_snapshot(tmp_path):
    snapshot = {
        "metadata": {
            "source": "coingecko",
        },
        "data": [
            {"id": "bitcoin", "symbol": "btc"},
            {"id": "ethereum", "symbol": "eth"},
        ],
    }

    file_path = tmp_path / "market_snapshot.json"

    with file_path.open("w", encoding="utf-8") as file:
        json.dump(snapshot, file)

    return file_path


@pytest.fixture
def ingestion(mock_client, storage):
    return HistoricalIngestion(
        client=mock_client,
        storage=storage,
    )


def test_historical_ingestion_success(
    ingestion,
    mock_client,
    market_snapshot,
):
    result = ingestion.run(market_snapshot)

    assert result["total_coins"] == 2
    assert result["successful_count"] == 2
    assert result["failed_count"] == 0

    assert len(result["successful"]) == 2

    for item in result["successful"]:
        assert item["file_path"].exists()

    assert mock_client.get_coin_market_chart.call_count == 2


def test_historical_payload_is_preserved(
    ingestion,
    market_snapshot,
):
    result = ingestion.run(market_snapshot)

    for item in result["successful"]:
        with item["file_path"].open(encoding="utf-8") as file:
            saved_data = json.load(file)

        assert "prices" in saved_data["data"]
        assert "market_caps" in saved_data["data"]
        assert "total_volumes" in saved_data["data"]


def test_historical_data_uses_correct_coin_partition(
    ingestion,
    market_snapshot,
):
    result = ingestion.run(market_snapshot)

    for item in result["successful"]:
        coin_id = item["coin_id"]

        assert f"coin_id={coin_id}" in str(item["file_path"])


def test_duplicate_coin_ids_are_processed_once(
    ingestion,
    mock_client,
    market_snapshot,
):
    snapshot = json.loads(market_snapshot.read_text(encoding="utf-8"))

    snapshot["data"].append({"id": "bitcoin", "symbol": "btc"})

    market_snapshot.write_text(
        json.dumps(snapshot),
        encoding="utf-8",
    )

    result = ingestion.run(market_snapshot)

    assert result["total_coins"] == 2
    assert result["successful_count"] == 2
    assert mock_client.get_coin_market_chart.call_count == 2


def test_individual_coin_failure_does_not_stop_ingestion(
    ingestion,
    mock_client,
    market_snapshot,
):
    def historical_response(coin_id, **kwargs):
        if coin_id == "bitcoin":
            raise RuntimeError("Simulated API failure")

        return {
            "prices": [],
            "market_caps": [],
            "total_volumes": [],
        }

    mock_client.get_coin_market_chart.side_effect = historical_response

    result = ingestion.run(market_snapshot)

    assert result["total_coins"] == 2
    assert result["successful_count"] == 1
    assert result["failed_count"] == 1

    assert result["successful"][0]["coin_id"] == "ethereum"
    assert result["failed"][0]["coin_id"] == "bitcoin"


def test_all_historical_files_share_run_id_and_timestamp(
    ingestion,
    market_snapshot,
):
    result = ingestion.run(market_snapshot)

    for item in result["successful"]:
        with item["file_path"].open(encoding="utf-8") as file:
            saved_data = json.load(file)

        metadata = saved_data["metadata"]

        assert metadata["run_id"] == result["run_id"]
        assert metadata["ingestion_timestamp"] == result["ingestion_timestamp"]


def test_missing_market_snapshot_raises_error(
    ingestion,
    tmp_path,
):
    missing_path = tmp_path / "missing.json"

    with pytest.raises(FileNotFoundError):
        ingestion.run(missing_path)


@pytest.mark.parametrize("days", [0, -1, 365.5, True])
def test_invalid_days_value_is_rejected(
    ingestion,
    market_snapshot,
    days,
):
    with pytest.raises(ValueError, match="days must be a positive integer"):
        ingestion.run(market_snapshot, days=days)


def test_empty_market_snapshot_is_rejected(
    ingestion,
    tmp_path,
):
    snapshot_path = tmp_path / "empty.json"

    snapshot_path.write_text(
        json.dumps({"data": []}),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="No cryptocurrency IDs found"):
        ingestion.run(snapshot_path)
