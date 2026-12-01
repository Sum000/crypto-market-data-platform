import json
from unittest.mock import MagicMock

import pytest

from crypto_market_data.ingestion.market_ingestion import MarketIngestion
from crypto_market_data.storage.local_storage import LocalBronzeStorage


@pytest.fixture
def mock_client():
    client = MagicMock()

    client.get_markets.return_value = [
        {"id": "bitcoin", "symbol": "btc", "current_price": 90000},
        {"id": "ethereum", "symbol": "eth", "current_price": 3000},
    ]

    client.get_global_market_data.return_value = {
        "data": {
            "active_cryptocurrencies": 10000,
            "markets": 500,
        }
    }

    return client


@pytest.fixture
def storage(tmp_path):
    return LocalBronzeStorage(base_path=tmp_path)


@pytest.fixture
def ingestion(mock_client, storage):
    return MarketIngestion(
        client=mock_client,
        storage=storage,
    )


def test_market_ingestion_success(
    ingestion,
    mock_client,
):
    result = ingestion.run()

    assert result["run_id"]
    assert result["ingestion_timestamp"]

    assert result["market_snapshot_path"].exists()
    assert result["global_market_path"].exists()

    mock_client.get_markets.assert_called_once()
    mock_client.get_global_market_data.assert_called_once()


def test_market_snapshot_payload_is_preserved(
    ingestion,
    mock_client,
):
    result = ingestion.run()

    with result["market_snapshot_path"].open(encoding="utf-8") as file:
        saved_data = json.load(file)

    assert saved_data["data"] == mock_client.get_markets.return_value


def test_global_market_payload_is_preserved(
    ingestion,
    mock_client,
):
    result = ingestion.run()

    with result["global_market_path"].open(encoding="utf-8") as file:
        saved_data = json.load(file)

    assert saved_data["data"] == (mock_client.get_global_market_data.return_value)


def test_both_datasets_share_same_run_id(
    ingestion,
):
    result = ingestion.run()

    with result["market_snapshot_path"].open(encoding="utf-8") as file:
        market_data = json.load(file)

    with result["global_market_path"].open(encoding="utf-8") as file:
        global_data = json.load(file)

    assert (
        market_data["metadata"]["run_id"]
        == global_data["metadata"]["run_id"]
        == result["run_id"]
    )


def test_both_datasets_share_same_ingestion_timestamp(
    ingestion,
):
    result = ingestion.run()

    with result["market_snapshot_path"].open(encoding="utf-8") as file:
        market_data = json.load(file)

    with result["global_market_path"].open(encoding="utf-8") as file:
        global_data = json.load(file)

    assert (
        market_data["metadata"]["ingestion_timestamp"]
        == global_data["metadata"]["ingestion_timestamp"]
        == result["ingestion_timestamp"]
    )


def test_global_api_failure_propagates(
    ingestion,
    mock_client,
):
    mock_client.get_global_market_data.side_effect = RuntimeError(
        "Simulated API failure"
    )

    with pytest.raises(
        RuntimeError,
        match="Simulated API failure",
    ):
        ingestion.run()

    mock_client.get_markets.assert_called_once()
    mock_client.get_global_market_data.assert_called_once()


def test_market_api_failure_stops_ingestion(
    ingestion,
    mock_client,
):
    mock_client.get_markets.side_effect = RuntimeError("Market API unavailable")

    with pytest.raises(
        RuntimeError,
        match="Market API unavailable",
    ):
        ingestion.run()

    mock_client.get_markets.assert_called_once()
    mock_client.get_global_market_data.assert_not_called()
