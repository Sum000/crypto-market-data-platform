import logging
import time
from time import perf_counter

import requests

from crypto_market_data.common.config import settings

logger = logging.getLogger(__name__)


class CoinGeckoAPIError(Exception):
    """Raised when a CoinGecko API request fails."""


class CoinGeckoClient:
    """Client for interacting with the CoinGecko Demo API."""

    RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}

    def __init__(self):
        self.base_url = settings.base_url.rstrip("/")
        self.api_key = settings.api_key
        self.timeout = settings.request_timeout
        self.max_retries = settings.max_retries

        self.session = requests.Session()
        self.session.headers.update({"x-cg-demo-api-key": self.api_key})

    def request(self, endpoint, params=None):
        """
        Send a GET request to CoinGecko with retry handling and logging.

        Args:
            endpoint: API endpoint to request.
            params: Optional query parameters.

        Returns:
            Parsed JSON response.

        Raises:
            CoinGeckoAPIError: If the request fails.
        """

        url = f"{self.base_url}/{endpoint.lstrip('/')}"
        start_time = perf_counter()

        logger.info(
            "CoinGecko request started | endpoint=%s",
            endpoint,
        )

        for attempt in range(self.max_retries + 1):
            try:
                response = self.session.get(
                    url,
                    params=params,
                    timeout=self.timeout,
                )

                # Handle temporary HTTP failures.
                if response.status_code in self.RETRYABLE_STATUS_CODES:

                    if attempt < self.max_retries:
                        retry_after = response.headers.get("Retry-After")

                        if response.status_code == 429 and retry_after:
                            try:
                                delay = max(0, float(retry_after))
                            except ValueError:
                                delay = min(2**attempt, 30)
                        else:
                            delay = min(2**attempt, 30)

                        logger.warning(
                            "Temporary API failure | endpoint=%s | "
                            "status=%s | retry=%s | delay=%ss",
                            endpoint,
                            response.status_code,
                            attempt + 1,
                            delay,
                        )

                        time.sleep(delay)
                        continue

                    # All retry attempts have been exhausted.
                    logger.error(
                        "Request failed after all retries | " "endpoint=%s | status=%s",
                        endpoint,
                        response.status_code,
                    )

                    raise CoinGeckoAPIError(
                        "CoinGecko request failed after all retry attempts. "
                        f"Last HTTP status: {response.status_code}."
                    )

                # Raise errors for non-retryable HTTP responses.
                response.raise_for_status()

                # Parse the JSON response.
                try:
                    data = response.json()
                except requests.exceptions.JSONDecodeError as error:
                    logger.error(
                        "Invalid JSON response | endpoint=%s",
                        endpoint,
                    )

                    raise CoinGeckoAPIError(
                        "CoinGecko returned an invalid JSON response."
                    ) from error

                duration = perf_counter() - start_time

                logger.info(
                    "CoinGecko request successful | endpoint=%s | "
                    "status=%s | duration=%.2fs",
                    endpoint,
                    response.status_code,
                    duration,
                )

                return data

            except (requests.Timeout, requests.ConnectionError) as error:

                if attempt < self.max_retries:
                    delay = min(2**attempt, 30)

                    logger.warning(
                        "Network failure | endpoint=%s | "
                        "retry=%s | delay=%ss | error=%s",
                        endpoint,
                        attempt + 1,
                        delay,
                        type(error).__name__,
                    )

                    time.sleep(delay)
                    continue

                logger.error(
                    "Request failed after all retries | endpoint=%s",
                    endpoint,
                )

                raise CoinGeckoAPIError(
                    "CoinGecko request failed after all retry attempts."
                ) from error

            except requests.HTTPError as error:
                logger.error(
                    "HTTP request failed | endpoint=%s | status=%s",
                    endpoint,
                    response.status_code,
                )

                raise CoinGeckoAPIError(
                    f"CoinGecko returned HTTP {response.status_code}."
                ) from error

        raise CoinGeckoAPIError("CoinGecko request failed after all retry attempts.")

    def get_markets(
        self,
        vs_currency="usd",
        order="market_cap_desc",
        per_page=20,
        page=1,
        sparkline=False,
    ):
        """Retrieve current cryptocurrency market data."""

        params = {
            "vs_currency": vs_currency,
            "order": order,
            "per_page": per_page,
            "page": page,
            "sparkline": str(sparkline).lower(),
        }

        return self.request("coins/markets", params=params)

    def get_coin_market_chart(
        self,
        coin_id,
        vs_currency="usd",
        days=365,
    ):
        """Retrieve historical market data for a cryptocurrency."""

        params = {
            "vs_currency": vs_currency,
            "days": days,
        }

        endpoint = f"coins/{coin_id}/market_chart"

        return self.request(endpoint, params=params)

    def get_global_market_data(self):
        """Retrieve current global cryptocurrency market statistics."""

        return self.request("global")

    def get_coins_list(self):
        """Retrieve the cryptocurrency reference list."""

        return self.request("coins/list")

    def close(self):
        """Close the underlying HTTP session."""

        self.session.close()
