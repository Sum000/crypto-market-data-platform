import json
from pathlib import Path

RUN_ID = "ff0389e72a1d4f40bf64b31667661ce6"

BRONZE_PATH = Path("data") / "bronze" / "coingecko" / "historical"


def main():
    files = list(
        BRONZE_PATH.glob(f"coin_id=*/ingestion_date=*/market_chart_{RUN_ID}.json")
    )

    print(f"Historical files found: {len(files)}")

    if len(files) != 20:
        raise ValueError(f"Expected 20 files, found {len(files)}")

    results = []

    for file_path in sorted(files):
        with file_path.open(encoding="utf-8") as file:
            record = json.load(file)

        metadata = record["metadata"]
        data = record["data"]

        prices = data["prices"]
        market_caps = data["market_caps"]
        volumes = data["total_volumes"]

        timestamps = [item[0] for item in prices]

        aligned = (
            len(prices) == len(market_caps) == len(volumes)
            and [item[0] for item in market_caps] == timestamps
            and [item[0] for item in volumes] == timestamps
        )

        unique = len(timestamps) == len(set(timestamps))
        sorted_timestamps = timestamps == sorted(timestamps)

        valid_timestamps = all(
            isinstance(ts, (int, float)) and ts > 0 for ts in timestamps
        )

        result = {
            "coin_id": metadata["coin_id"],
            "observations": len(prices),
            "arrays_aligned": aligned,
            "timestamps_unique": unique,
            "timestamps_sorted": sorted_timestamps,
            "timestamps_valid": valid_timestamps,
        }

        results.append(result)

    for result in results:
        print(result)

    checks_passed = all(
        result["arrays_aligned"]
        and result["timestamps_unique"]
        and result["timestamps_sorted"]
        and result["timestamps_valid"]
        for result in results
    )

    print("\nOverall validation:", "PASSED" if checks_passed else "FAILED")

    if not checks_passed:
        raise ValueError("Historical Bronze validation failed")


if __name__ == "__main__":
    main()
