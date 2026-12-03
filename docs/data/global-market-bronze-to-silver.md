# Global Market: Bronze to Silver

## 1. Overview

This document describes the transformation of CoinGecko's global market statistics from the Bronze layer (raw JSON) into the Silver layer (standardized Parquet).

Unlike individual cryptocurrency market snapshots, the global endpoint provides aggregate market statistics, currency-based metrics, market-cap dominance and market sentiment.

## 2. Source

- **API endpoint:** `global`
- **Dataset:** `global_market`
- **Source format:** JSON
- **Run ID:** `a061747ff5464f1895eceb3646a3d9ef`

The Bronze envelope contains ingestion metadata and the nested global market response.

## 3. Transformation design

The `GlobalMarketTransformer` produces three Silver datasets from one Bronze source file.

### 3.1 Global market snapshots

One record per ingestion run.

Contains:
- Active cryptocurrencies
- Upcoming, ongoing and ended ICOs
- Number of markets
- 24-hour market-cap change percentage
- 24-hour volume change percentage
- Fear-and-greed value and sentiment
- Source update timestamp
- Ingestion metadata

The nested `fear_and_greed_index` object is flattened into `fear_and_greed_value` and `fear_and_greed_sentiment`.

### 3.2 Global currency metrics

The source provides two dynamic currency maps:

- `total_market_cap`
- `total_volume`

Both maps are normalized into a common row-based structure.

Each record contains:
- `metric_name`
- `currency`
- `value`
- `ingestion_run_id`
- `source_updated_at`
- `ingested_at`

The logical uniqueness key is:

`(ingestion_run_id, metric_name, currency)`

### 3.3 Global market dominance

The `market_cap_percentage` map is transformed into one row per asset.

Each record contains:
- `asset`
- `market_cap_percentage`
- `ingestion_run_id`
- `source_updated_at`
- `ingested_at`

The logical uniqueness key is:

`(ingestion_run_id, asset)`

## 4. Storage layout

```text
data/
└── silver/
    └── coingecko/
        └── global_market/
            ├── snapshots/
            │   └── ingestion_date=YYYY-MM-DD/
            │       └── global_snapshot_<run_id>.parquet
            ├── currency_metrics/
            │   └── ingestion_date=YYYY-MM-DD/
            │       └── global_currency_metrics_<run_id>.parquet
            └── market_dominance/
                └── ingestion_date=YYYY-MM-DD/
                    └── market_dominance_<run_id>.parquet
```

All three datasets use Snappy-compressed Parquet.

## 5. Data type and timestamp handling

- Integer statistics use `int64`.
- Currency values and percentage metrics use `float64`.
- Currency codes, asset identifiers and sentiment labels use strings.
- The API's `updated_at` Unix timestamp is expressed in seconds and converted into a UTC timestamp.
- The Bronze ingestion timestamp is normalized to UTC.
- The same run ID and ingestion timestamp are propagated across all three Silver datasets.

## 6. Dynamic map handling

Currency and asset keys are preserved as supplied by CoinGecko.

The transformation does not create a fixed column for every currency or asset. Instead, it stores keys as row values.

This avoids schema changes when CoinGecko adds or removes currencies or dominance entries.

The inspected source run contained:

| Source map | Entries |
|---|---:|
| Total market capitalization | 63 |
| Total trading volume | 63 |
| Market-cap dominance | 10 |

## 7. Data quality and validation

The transformer validates:
- Bronze envelope, source and dataset metadata
- Required scalar statistics
- Numeric values and finite-number constraints
- Currency and dominance map structures
- Fear-and-greed structure
- Unix timestamp validity
- Ingestion timestamp timezone
- Duplicate logical keys

The independent quality audit checks:
- Expected schemas and row counts
- Null values
- Run ID consistency
- Source and ingestion timestamp consistency
- UTC timestamp validity
- Numeric value validity
- Currency metric distribution
- Dominance asset uniqueness and percentage range

### Validated result

| Dataset | Rows | Columns |
|---|---:|---:|
| Global market snapshots | 1 | 12 |
| Global currency metrics | 126 | 6 |
| Global market dominance | 10 | 5 |
| **Total** | **137** | — |

The independent quality audit completed with zero issues.

The complete project test suite passed with 121 tests at this milestone.

## 8. Design considerations and limitations

- The three outputs share a common ingestion run identifier.
- Currency and asset maps are dynamic; their entry counts are not permanent expectations.
- The observed 63 currency entries and 10 dominance entries describe the inspected run only.
- The global market snapshot represents the API response at collection time.
- Numeric fields currently use floating-point types. Financial precision requirements will be evaluated during Snowflake warehouse modeling.
- The fear-and-greed index is preserved as a value and sentiment label. Its historical source semantics and availability should be verified before building additional derived metrics.

## 9. Next step

The three Bronze-to-Silver transformations are complete. The next engineering milestone is to integrate them into a repeatable processing workflow, followed by orchestration and cloud storage integration.