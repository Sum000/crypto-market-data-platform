from crypto_market_data.common.logging_config import setup_logging
from crypto_market_data.ingestion.client import CoinGeckoClient

setup_logging()

client = CoinGeckoClient()

try:
    markets = client.get_markets()

    print("API request successful!")
    print(f"Number of cryptocurrencies: {len(markets)}")

    if markets:
        print("\nFirst cryptocurrency:")
        print(f"Name: {markets[0]['name']}")
        print(f"Symbol: {markets[0]['symbol']}")
        print(f"Price: ${markets[0]['current_price']}")

finally:
    client.close()
