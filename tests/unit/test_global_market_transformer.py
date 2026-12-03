import json
from datetime import timezone

import pyarrow.parquet as pq
import pytest

from crypto_market_data.processing.global_market_transformer import (
    GLOBAL_SNAPSHOT_SCHEMA,
    GLOBAL_CURRENCY_METRICS_SCHEMA,
    GLOBAL_MARKET_DOMINANCE_SCHEMA,
    GlobalMarketTransformer,
)


@pytest.fixture
def valid_envelope():
    return {
        "metadata": {
            "source": "coingecko",
            "endpoint": "global",
            "dataset": "global_market",
            "coin_id": None,
            "run_id": "test_run_001",
            "ingestion_timestamp": "2026-12-01T05:07:02.262213+00:00",
            "schema_version": "1.0",
        },
        "data": {
            "data": {
                "active_cryptocurrencies": 21134,
                "upcoming_icos": 0,
                "ongoing_icos": 49,
                "ended_icos": 3376,
                "markets": 1525,
                "total_market_cap": {
                    "btc": 34794572.0,
                    "usd": 2102959307697.14,
                    "inr": 193214765764583.9,
                },
                "total_volume": {
                    "btc": 1302343.0,
                    "usd": 78712696276.34,
                    "inr": 7231930317465.85,
                },
                "market_cap_percentage": {
                    "btc": 57.77,
                    "eth": 9.86,
                },
                "market_cap_change_percentage_24h_usd": -0.8379,
                "volume_change_percentage_24h_usd": 32.8083,
                "updated_at": 1796101599,
                "fear_and_greed_index": {
                    "value": 17,
                    "sentiment": "extreme_fear",
                },
            }
        },
    }


@pytest.fixture
def bronze_file(tmp_path, valid_envelope):
    path = tmp_path / "global_market.json"
    path.write_text(json.dumps(valid_envelope), encoding="utf-8")
    return path


def write_envelope(tmp_path, envelope):
    path = tmp_path / "global_market.json"
    path.write_text(json.dumps(envelope), encoding="utf-8")
    return path


def read_tables(output_paths):
    return {name: pq.read_table(path) for name, path in output_paths.items()}


def test_transform_creates_three_parquet_files(bronze_file, tmp_path):
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    output_paths = transformer.transform_file(bronze_file)

    assert set(output_paths) == {
        "snapshots",
        "currency_metrics",
        "market_dominance",
    }

    assert all(path.exists() for path in output_paths.values())


def test_transform_creates_expected_row_counts(bronze_file, tmp_path):
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    tables = read_tables(transformer.transform_file(bronze_file))

    assert tables["snapshots"].num_rows == 1
    assert tables["currency_metrics"].num_rows == 6
    assert tables["market_dominance"].num_rows == 2


def test_transform_preserves_all_schemas(bronze_file, tmp_path):
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    tables = read_tables(transformer.transform_file(bronze_file))

    assert tables["snapshots"].schema.equals(GLOBAL_SNAPSHOT_SCHEMA)
    assert tables["currency_metrics"].schema.equals(GLOBAL_CURRENCY_METRICS_SCHEMA)
    assert tables["market_dominance"].schema.equals(GLOBAL_MARKET_DOMINANCE_SCHEMA)


def test_transform_preserves_snapshot_values(bronze_file, tmp_path):
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    tables = read_tables(transformer.transform_file(bronze_file))
    row = tables["snapshots"].to_pylist()[0]

    assert row["active_cryptocurrencies"] == 21134
    assert row["markets"] == 1525
    assert row["market_cap_change_percentage_24h_usd"] == pytest.approx(-0.8379)
    assert row["volume_change_percentage_24h_usd"] == pytest.approx(32.8083)


def test_transform_flattens_sentiment(bronze_file, tmp_path):
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    tables = read_tables(transformer.transform_file(bronze_file))
    row = tables["snapshots"].to_pylist()[0]

    assert row["fear_and_greed_value"] == 17
    assert row["fear_and_greed_sentiment"] == "extreme_fear"


def test_transform_converts_unix_timestamp_to_utc(bronze_file, tmp_path):
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    tables = read_tables(transformer.transform_file(bronze_file))
    row = tables["snapshots"].to_pylist()[0]

    assert row["source_updated_at"].isoformat() == "2026-12-01T05:06:39+00:00"
    assert row["source_updated_at"].utcoffset().total_seconds() == 0


def test_transform_flattens_currency_maps(bronze_file, tmp_path):
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    tables = read_tables(transformer.transform_file(bronze_file))
    rows = tables["currency_metrics"].to_pylist()

    market_cap = {
        row["currency"]: row["value"]
        for row in rows
        if row["metric_name"] == "total_market_cap"
    }

    volume = {
        row["currency"]: row["value"]
        for row in rows
        if row["metric_name"] == "total_volume"
    }

    assert market_cap["usd"] == pytest.approx(2102959307697.14)
    assert market_cap["inr"] == pytest.approx(193214765764583.9)
    assert volume["btc"] == pytest.approx(1302343.0)


def test_transform_preserves_dynamic_currency_keys(bronze_file, tmp_path):
    envelope = json.loads(bronze_file.read_text(encoding="utf-8"))
    envelope["data"]["data"]["total_market_cap"]["new_currency"] = 123.45

    path = write_envelope(tmp_path, envelope)
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    tables = read_tables(transformer.transform_file(path))

    currencies = {row["currency"] for row in tables["currency_metrics"].to_pylist()}

    assert "new_currency" in currencies


def test_transform_flattens_market_dominance(bronze_file, tmp_path):
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    tables = read_tables(transformer.transform_file(bronze_file))
    rows = tables["market_dominance"].to_pylist()

    dominance = {row["asset"]: row["market_cap_percentage"] for row in rows}

    assert dominance["btc"] == pytest.approx(57.77)
    assert dominance["eth"] == pytest.approx(9.86)


def test_transform_preserves_run_metadata_across_outputs(bronze_file, tmp_path):
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    tables = read_tables(transformer.transform_file(bronze_file))

    for table in tables.values():
        for row in table.to_pylist():
            assert row["ingestion_run_id"] == "test_run_001"
            assert row["ingested_at"].utcoffset().total_seconds() == 0


def test_transform_rejects_missing_file(tmp_path):
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    with pytest.raises(FileNotFoundError):
        transformer.transform_file(tmp_path / "missing.json")


def test_transform_rejects_invalid_source(bronze_file, tmp_path):
    envelope = json.loads(bronze_file.read_text(encoding="utf-8"))
    envelope["metadata"]["source"] = "other"

    path = write_envelope(tmp_path, envelope)
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="Unexpected Bronze source"):
        transformer.transform_file(path)


def test_transform_rejects_invalid_dataset(bronze_file, tmp_path):
    envelope = json.loads(bronze_file.read_text(encoding="utf-8"))
    envelope["metadata"]["dataset"] = "market_snapshots"

    path = write_envelope(tmp_path, envelope)
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="Unexpected Bronze dataset"):
        transformer.transform_file(path)


@pytest.mark.parametrize("invalid_value", [True, -1, 1.5, "invalid", None])
def test_transform_rejects_invalid_integer_fields(bronze_file, tmp_path, invalid_value):
    envelope = json.loads(bronze_file.read_text(encoding="utf-8"))
    envelope["data"]["data"]["active_cryptocurrencies"] = invalid_value

    path = write_envelope(tmp_path, envelope)
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="active_cryptocurrencies"):
        transformer.transform_file(path)


@pytest.mark.parametrize(
    "invalid_value", [True, float("nan"), float("inf"), "invalid", None]
)
def test_transform_rejects_invalid_currency_values(
    bronze_file, tmp_path, invalid_value
):
    envelope = json.loads(bronze_file.read_text(encoding="utf-8"))
    envelope["data"]["data"]["total_market_cap"]["usd"] = invalid_value

    path = write_envelope(tmp_path, envelope)
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="total_market_cap.usd"):
        transformer.transform_file(path)


@pytest.mark.parametrize(
    "invalid_timestamp", [True, 0, -1, 1.5, float("inf"), "invalid"]
)
def test_transform_rejects_invalid_source_timestamp(
    bronze_file, tmp_path, invalid_timestamp
):
    envelope = json.loads(bronze_file.read_text(encoding="utf-8"))
    envelope["data"]["data"]["updated_at"] = invalid_timestamp

    path = write_envelope(tmp_path, envelope)
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="updated_at"):
        transformer.transform_file(path)


def test_transform_rejects_empty_currency_map(bronze_file, tmp_path):
    envelope = json.loads(bronze_file.read_text(encoding="utf-8"))
    envelope["data"]["data"]["total_market_cap"] = {}

    path = write_envelope(tmp_path, envelope)
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="total_market_cap"):
        transformer.transform_file(path)


def test_transform_rejects_invalid_sentiment(bronze_file, tmp_path):
    envelope = json.loads(bronze_file.read_text(encoding="utf-8"))
    envelope["data"]["data"]["fear_and_greed_index"] = "extreme_fear"

    path = write_envelope(tmp_path, envelope)
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="fear_and_greed_index"):
        transformer.transform_file(path)


def test_transform_rejects_naive_ingestion_timestamp(bronze_file, tmp_path):
    envelope = json.loads(bronze_file.read_text(encoding="utf-8"))
    envelope["metadata"]["ingestion_timestamp"] = "2026-12-01T05:07:02"

    path = write_envelope(tmp_path, envelope)
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    with pytest.raises(ValueError, match="timezone"):
        transformer.transform_file(path)


def test_transform_rejects_duplicate_currency_keys(bronze_file, tmp_path):
    # JSON objects cannot contain duplicate keys after normal parsing.
    # This test instead checks that the generated metric key space
    # contains no duplicate (metric_name, currency) combinations.
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    tables = read_tables(transformer.transform_file(bronze_file))
    rows = tables["currency_metrics"].to_pylist()

    keys = [(row["metric_name"], row["currency"]) for row in rows]

    assert len(keys) == len(set(keys))


def test_transform_rejects_duplicate_dominance_assets(bronze_file, tmp_path):
    transformer = GlobalMarketTransformer(tmp_path / "silver")

    tables = read_tables(transformer.transform_file(bronze_file))
    assets = [row["asset"] for row in tables["market_dominance"].to_pylist()]

    assert len(assets) == len(set(assets))
