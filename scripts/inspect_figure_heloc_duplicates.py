import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

RUN_ID = "ff0389e72a1d4f40bf64b31667661ce6"

project_root = Path(__file__).resolve().parents[1]
historical_dir = project_root / "data" / "bronze" / "coingecko" / "historical"

files = list(
    historical_dir.glob(
        f"coin_id=figure-heloc/ingestion_date=*/market_chart_{RUN_ID}.json"
    )
)

if len(files) != 1:
    raise FileNotFoundError(f"Expected one file, found {len(files)}")

with files[0].open("r", encoding="utf-8") as file:
    envelope = json.load(file)

prices = envelope["data"]["prices"]

observations_by_date = defaultdict(list)

for timestamp, price in prices:
    date = datetime.fromtimestamp(timestamp / 1000, tz=timezone.utc).date()

    observations_by_date[date].append(
        {
            "timestamp": timestamp,
            "utc_time": datetime.fromtimestamp(
                timestamp / 1000, tz=timezone.utc
            ).isoformat(),
            "price": price,
        }
    )

duplicates = {
    date: observations
    for date, observations in observations_by_date.items()
    if len(observations) > 1
}

print(f"Total observations: {len(prices)}")
print(f"Unique dates: {len(observations_by_date)}")
print(f"Dates with multiple observations: {len(duplicates)}")

for date, observations in sorted(duplicates.items()):
    print(f"\nDate: {date}")

    for observation in observations:
        print(observation)
