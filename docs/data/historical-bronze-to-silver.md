# Historical Bronze-to-Silver Pipeline

## 1. Overview

This document describes the historical cryptocurrency market data transformation from the Bronze layer (raw CoinGecko JSON) into the Silver layer (standardized Parquet).

The pipeline processes historical price, market capitalization, and trading volume observations for the 20 cryptocurrencies selected during the initial historical ingestion.

## 2. Source data

**Source:** CoinGecko API  
**Endpoint:** `/coins/{id}/market_chart`  
**Quote currency:** USD  
**Historical period:** Up to 365 days  
**Ingestion run ID:** `ff0389e72a1d4f40bf64b31667661ce6`

Each Bronze JSON file contains three observation arrays:

- `prices`
- `market_caps`
- `total_volumes`

Each observation consists of a Unix timestamp in milliseconds and its corresponding numeric value.

## 3. Transformation implementation

**Technology:** Python and PyArrow  
**Input format:** JSON  
**Output format:** Parquet  
**Compression:** Snappy

The transformation performs the following operations:

1. Reads the Bronze JSON envelope and validates required metadata.
2. Validates the three historical observation arrays.
3. Converts each array into a timestamp-keyed mapping.
4. Checks timestamp alignment across prices, market caps, and volumes.
5. Rejects duplicate timestamps and invalid numeric values.
6. Converts Unix milliseconds into UTC timestamps.
7. Derives the UTC observation date.
8. Creates a typed PyArrow table.
9. Writes the resulting table to Parquet.
10. Reads the Parquet file back and verifies its row count and schema.

## 4. Silver schema

| Column | Data type |
|---|---|
| coin_id | STRING |
| observed_at | TIMESTAMP (UTC) |
| observation_date | DATE |
| price_usd | FLOAT64 |
| market_cap_usd | FLOAT64 |
| total_volume_usd | FLOAT64 |
| ingestion_run_id | STRING |
| ingested_at | TIMESTAMP (UTC) |

The logical observation key is `(coin_id, observed_at)`.

Multiple observations on the same calendar date are preserved when their timestamps differ.

## 5. Storage layout

```text
data/
└── silver/
    └── coingecko/
        ├── coin_id=bitcoin/
        │   └── historical_<run_id>.parquet
        ├── coin_id=ethereum/
        │   └── historical_<run_id>.parquet
        └── ...
```

One Parquet file is generated per coin per ingestion run.

## 6. Historical coverage findings

The initial transformation processed 20 cryptocurrency datasets.

| Coverage | Number of coins | Observations per coin |
|---|---:|---:|
| Standard coverage | 19 | 366 |
| Figure Heloc | 1 | 333 |
| Total | 20 | 7,287 |

Figure Heloc contains 33 missing UTC calendar dates within its observed date range (December 2, 2025 to December 1, 2026).

December 1, 2026 contains two observations with different timestamps. Both are preserved.

Missing dates are not artificially generated or filled with zero values. Source observations are retained as received.

## 7. Data quality and testing

The historical transformer has 24 dedicated unit test cases covering:

- Successful transformation
- Parquet schema and row count
- Value preservation
- UTC timestamp handling
- Missing files and metadata
- Invalid ingestion timestamps
- Missing and empty arrays
- Mismatched timestamps
- Duplicate timestamps
- Invalid numeric values
- Invalid timestamps

The complete project unit test suite passed with 68 tests.

The independent Silver quality audit verified:

- 20 Parquet files
- 20 unique cryptocurrencies
- 7,287 total observations
- Expected Parquet schema
- UTC timestamps
- Observation-date consistency
- Numeric value validity
- Timestamp uniqueness and chronological ordering
- Ingestion run ID consistency

**Final audit result: PASSED — zero audit issues.**

## 8. Current limitations

- Historical coverage reflects the current top-20 selection, not reconstructed historical top-20 membership.
- Missing source dates are preserved as missing.
- The current implementation creates one file per coin per run; partitioning and file sizing can be revisited as data volume grows.
- The transformation currently uses FLOAT64 for numeric market values. Precision requirements should be reviewed before warehouse loading.
- This milestone covers historical datasets. Current market snapshots and global market data require their own Silver transformations.

## 9. Next steps

1. Implement Silver transformation for current market snapshots.
2. Implement Silver transformation for global market data.
3. Extend data quality checks and tests.
4. Integrate the transformations into the orchestration workflow.