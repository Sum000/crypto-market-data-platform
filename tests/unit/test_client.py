import pytest
import requests

from unittest.mock import Mock, patch

from crypto_market_data.ingestion.client import (
    CoinGeckoClient,
    CoinGeckoAPIError,
)


@pytest.fixture
def client():
    """Create a CoinGecko client for each test."""

    api_client = CoinGeckoClient()

    yield api_client

    api_client.close()


def create_mock_response(status_code=200, json_data=None, headers=None):
    """Create a simulated HTTP response."""

    response = Mock()

    response.status_code = status_code
    response.headers = headers or {}

    response.json.return_value = json_data

    if status_code >= 400:
        response.raise_for_status.side_effect = requests.HTTPError(
            f"HTTP {status_code}"
        )

    return response


def test_successful_request(client):
    """Verify that a successful request returns JSON data."""

    expected_data = {"id": "bitcoin", "symbol": "btc", "name": "Bitcoin"}

    mock_response = create_mock_response(json_data=expected_data)

    with patch.object(client.session, "get", return_value=mock_response):

        result = client.request("coins/bitcoin")

    assert result == expected_data


def test_api_key_is_included_in_headers(client):
    """Verify that the API key is configured in session headers."""

    assert client.session.headers["x-cg-demo-api-key"] == client.api_key


def test_request_parameters(client):
    """Verify that query parameters are passed correctly."""

    expected_data = []

    mock_response = create_mock_response(json_data=expected_data)

    params = {"vs_currency": "usd", "per_page": 20}

    with patch.object(client.session, "get", return_value=mock_response) as mock_get:

        client.request("coins/markets", params=params)

    mock_get.assert_called_once_with(
        f"{client.base_url}/coins/markets", params=params, timeout=client.timeout
    )


def test_unauthorized_request_fails_without_retry(client):
    """Verify that HTTP 401 does not trigger retries."""

    mock_response = create_mock_response(status_code=401)

    with patch.object(client.session, "get", return_value=mock_response) as mock_get:

        with pytest.raises(CoinGeckoAPIError):
            client.request("coins/markets")

    assert mock_get.call_count == 1


@pytest.mark.parametrize("status_code", [429, 500])
def test_temporary_api_failure_retries(client, status_code):
    """Verify that temporary API failures trigger retries."""

    failed_response = create_mock_response(status_code=status_code)

    successful_response = create_mock_response(json_data={"success": True})

    with patch.object(
        client.session, "get", side_effect=[failed_response, successful_response]
    ) as mock_get:

        with patch("crypto_market_data.ingestion.client.time.sleep") as mock_sleep:

            result = client.request("coins/markets")

    assert result == {"success": True}
    assert mock_get.call_count == 2
    mock_sleep.assert_called_once()


def test_rate_limit_respects_retry_after(client):
    """Verify that HTTP 429 respects the Retry-After header."""

    failed_response = create_mock_response(
        status_code=429, headers={"Retry-After": "5"}
    )

    successful_response = create_mock_response(json_data={"success": True})

    with patch.object(
        client.session, "get", side_effect=[failed_response, successful_response]
    ):

        with patch("crypto_market_data.ingestion.client.time.sleep") as mock_sleep:

            client.request("coins/markets")

    mock_sleep.assert_called_once_with(5.0)


def test_connection_timeout_retries(client):
    """Verify that connection timeouts trigger retries."""

    successful_response = create_mock_response(json_data={"success": True})

    with patch.object(
        client.session,
        "get",
        side_effect=[requests.Timeout("Connection timed out"), successful_response],
    ) as mock_get:

        with patch("crypto_market_data.ingestion.client.time.sleep") as mock_sleep:

            result = client.request("coins/markets")

    assert result == {"success": True}
    assert mock_get.call_count == 2
    mock_sleep.assert_called_once()


def test_invalid_json_raises_api_error(client):
    """Verify that invalid JSON is converted to an API error."""

    mock_response = create_mock_response()

    mock_response.json.side_effect = requests.exceptions.JSONDecodeError(
        "Invalid JSON", "", 0
    )

    with patch.object(client.session, "get", return_value=mock_response):

        with pytest.raises(CoinGeckoAPIError, match="invalid JSON"):
            client.request("coins/markets")


@pytest.mark.parametrize("status_code", [403, 404])
def test_permanent_http_errors_fail_without_retry(client, status_code):
    """Verify that permanent HTTP errors are not retried."""

    mock_response = create_mock_response(status_code=status_code)

    with patch.object(client.session, "get", return_value=mock_response) as mock_get:

        with pytest.raises(CoinGeckoAPIError):
            client.request("coins/markets")

    assert mock_get.call_count == 1


def test_server_error_exhausts_all_retries(client):
    """Verify that the client fails after exhausting all retries."""

    failed_response = create_mock_response(status_code=500)

    total_attempts = client.max_retries + 1

    with patch.object(client.session, "get", return_value=failed_response) as mock_get:

        with patch("crypto_market_data.ingestion.client.time.sleep") as mock_sleep:

            with pytest.raises(CoinGeckoAPIError, match="all retry attempts"):
                client.request("coins/markets")

    assert mock_get.call_count == total_attempts
    assert mock_sleep.call_count == client.max_retries


def test_invalid_retry_after_uses_exponential_backoff(client):
    """Verify fallback when Retry-After is not numeric."""

    failed_response = create_mock_response(
        status_code=429, headers={"Retry-After": "invalid"}
    )

    successful_response = create_mock_response(json_data={"success": True})

    with patch.object(
        client.session, "get", side_effect=[failed_response, successful_response]
    ):

        with patch("crypto_market_data.ingestion.client.time.sleep") as mock_sleep:

            result = client.request("coins/markets")

    assert result == {"success": True}
    mock_sleep.assert_called_once_with(1)


def test_connection_failures_exhaust_all_retries(client):
    """Verify failure after repeated connection timeouts."""

    total_attempts = client.max_retries + 1

    with patch.object(
        client.session, "get", side_effect=requests.Timeout("Connection timed out")
    ) as mock_get:

        with patch("crypto_market_data.ingestion.client.time.sleep") as mock_sleep:

            with pytest.raises(CoinGeckoAPIError, match="all retry attempts"):
                client.request("coins/markets")

    assert mock_get.call_count == total_attempts
    assert mock_sleep.call_count == client.max_retries


def test_close_session(client):
    """Verify that the HTTP session is closed."""

    with patch.object(client.session, "close") as mock_close:
        client.close()

    mock_close.assert_called_once()
