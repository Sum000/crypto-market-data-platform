# Market Snapshot: Bronze to Silver

## 1. Overview

This document describes the transformation of CoinGecko's current market snapshot data from the Bronze layer (raw JSON) into the Silver layer (standardized Parquet).

The ingestion workflow retrieves the current top 20 cryptocurrencies by market capitalization, quoted in USD.

## 2. Source

- **API endpoint:** `coins/markets`
- **Dataset:** `market_snapshots`
- **Source format:** JSON
- **Snapshot size in the validated run:** 20 cryptocurrency records
- **Source identifier:** CoinGecko coin ID
- **Run ID:** `a061747ff5464f1895eceb3646a3d9ef`

The Bronze file contains a metadata envelope and a list of market records. The metadata includes the source, endpoint, dataset, run ID, ingestion timestamp and schema version.

## 3. Silver transformation

The `MarketSnapshotTransformer` converts the Bronze JSON records into a typed PyArrow table and writes a Snappy-compressed Parquet file.

The transformation performs the following operations:

1. Validates the Bronze envelope, source, dataset and run metadata.
2. Validates required coin identifiers, names and symbols.
3. Validates numeric fields and rejects non-finite values.
4. Converts source timestamps to UTC.
5. Flattens the nested ROI object into three columns.
6. Preserves legitimate null values.
7. Rejects duplicate coin IDs within a snapshot.
8. Writes the resulting Parquet file and verifies its schema and row count.

## 4. ROI normalization

The source API provides ROI as a nested object containing:

- `times`
- `currency`
- `percentage`

Silver stores these as:

- `roi_times`
- `roi_currency`
- `roi_percentage`

When the source ROI object is null, all three Silver fields remain null.

## 5. Null handling

Null values are preserved rather than replaced with zero or arbitrary defaults.

For the validated snapshot, the following null counts were observed:

| Field | Null records |
|---|---:|
| `price_change_24h_usd` | 1 |
| `price_change_percentage_24h` | 1 |
| `market_cap_change_24h_usd` | 1 |
| `market_cap_change_percentage_24h` | 1 |
| `max_supply` | 12 |
| `roi_times` | 18 |
| `roi_currency` | 18 |
| `roi_percentage` | 18 |

These counts describe the inspected ingestion run, not permanent expectations for future snapshots.

## 6. Silver schema

The output contains 30 columns:

- **Identifiers and descriptive attributes:** `coin_id`, `symbol`, `name`, `image_url`
- **Market metrics:** price, market capitalization, rank, fully diluted valuation, volume, 24-hour high and low
- **Market changes:** absolute and percentage price and market-cap changes
- **Supply metrics:** circulating, total and maximum supply
- **Historical price references:** ATH and ATL values, percentages and timestamps
- **ROI:** times, currency and percentage
- **Operational metadata:** `last_updated`, `ingestion_run_id`, `ingested_at`

Numeric fields use `float64`, rank uses `int64`, strings use Arrow string types, and timestamps use UTC-aware timestamp types.

## 7. Storage layout

```text
data/
└── silver/
    └── coingecko/
        └── market_snapshots/
            └── ingestion_date=YYYY-MM-DD/
                └── market_snapshot_<run_id>.parquet
```

Each ingestion run produces one Parquet file containing all cryptocurrency records from that snapshot.

## 8. Data quality and validation

The transformer is covered by unit tests for:

- Successful Parquet creation
- Schema and row-count preservation
- Source-value preservation
- Null handling
- ROI normalization
- UTC timestamp conversion
- Duplicate coin ID rejection
- Invalid timestamps and numeric values
- Invalid ROI and market-cap rank
- Missing files and empty datasets

An independent quality audit reads the generated Parquet file and checks:

- Expected row and column counts
- Unique coin IDs
- Schema consistency
- Run ID consistency
- UTC timestamps
- Finite numeric values
- ROI field consistency
- Expected null counts for the audited run

### Validated result

| Check | Result |
|---|---:|
| Rows | 20 |
| Columns | 30 |
| Unique coin IDs | 20 |
| Audit issues | 0 |
| Quality audit | Passed |

The complete project test suite also passed with 87 tests at this milestone.

## 9. Design considerations and limitations

- Coin IDs are used as identifiers rather than symbols because symbols are not guaranteed to be unique.
- Null values are preserved to avoid changing the meaning of source data.
- Bronze remains the raw source of truth.
- Silver uses floating-point numeric types at this stage. Financial precision requirements will be assessed when designing Snowflake warehouse types.
- The audit's run ID and observed null counts are specific to the validated run. Future production validation should distinguish stable data-quality rules from run-specific expectations.
- The current snapshot represents the latest top 20 at collection time; it does not reconstruct historical top-20 membership.

## 10. Next step

Implement the Bronze-to-Silver transformation for CoinGecko global market statistics, then validate all three Silver datasets together.