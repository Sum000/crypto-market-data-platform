import json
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
    raise FileNotFoundError(
        f"Expected exactly one Figure Heloc file; found {len(files)}"
    )

with files[0].open("r", encoding="utf-8") as file:
    envelope = json.load(file)

prices = envelope["data"]["prices"]

timestamps = [point[0] for point in prices]

dates = sorted(
    {
        datetime.fromtimestamp(timestamp / 1000, tz=timezone.utc).date()
        for timestamp in timestamps
    }
)

first_date = dates[0]
last_date = dates[-1]

expected_dates = {
    (first_date + (last_date - first_date) * 0).fromordinal(
        first_date.toordinal() + offset
    )
    for offset in range((last_date - first_date).days + 1)
}

missing_dates = sorted(expected_dates - set(dates))

print(f"Coin: figure-heloc")
print(f"Observations: {len(prices)}")
print(f"Unique dates: {len(dates)}")
print(f"First observation: {first_date}")
print(f"Last observation: {last_date}")
print(f"Calendar days in range: {len(expected_dates)}")
print(f"Missing dates within range: {len(missing_dates)}")

if missing_dates:
    print("\nMissing UTC dates:")
    for missing_date in missing_dates:
        print(missing_date)
else:
    print("\nNo missing dates within the observed date range.")
