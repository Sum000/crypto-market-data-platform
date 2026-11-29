## Initial API Profiling

### Endpoint tested

- Endpoint: `/api/v3/coins/markets`
- HTTP method: GET
- Quote currency: USD
- Coin tested: Bitcoin (`bitcoin`)
- Response status: 200 OK
- Records returned: 1

### Observed response characteristics

- Response format: JSON array containing coin objects.
- Each coin object contains identifiers, descriptive attributes,
  market measurements, supply metrics, and timestamps.
- Numeric market values are returned as JSON numbers.
- Timestamps are returned as ISO 8601 strings in UTC.
- Nullable fields are present; `roi` was null in the Bitcoin sample.
- The `last_updated` field represents the source-reported update time.

### Initial data-engineering decisions

- Use CoinGecko's `id` as the source identifier.
- Preserve null values rather than replacing them with zero.
- Preserve the original API response in the raw data layer.
- Maintain separate source-update and pipeline-ingestion timestamps.
- Select and transform analytical fields in downstream processing.

### Limitations

These observations are based on a single Bitcoin response.
Further profiling is required across multiple cryptocurrencies
and repeated API observations.

## Multi-Coin API Profiling

### Endpoint tested

- Endpoint: `/coins/markets`
- HTTP method: GET
- Quote currency: USD
- Sorting: Market capitalization descending
- Requested records: 20
- Records visible in uploaded response: 19
- Observed HTTP response: Not included in uploaded content

### Observed characteristics

- Response format: JSON array of coin objects.
- Records share a broadly consistent set of fields.
- Some fields contain null values.
- The `roi` field can contain a nested object or null.
- Numeric values have varying decimal precision.
- Market capitalization ranking is included per record.
- All 19 visible records have the same `last_updated` timestamp.

### Data-quality observations

- The uploaded response contains 19 complete records rather than
  the requested 20.
- The reason is not yet established.
- Missing values occur in fields such as `max_supply` and `roi`.
- Source timestamps should be retained rather than replaced.

### Preliminary engineering decisions

- Use `id` as the source identifier.
- Store ranking as an observation attribute, not a permanent
  coin attribute.
- Preserve complete raw JSON.
- Support nullable and nested source fields in the raw layer.
- Do not round numeric values during ingestion.
- Allow the tracked top-20 universe to change over time.

## Historical Market Data Profiling

### Endpoint tested

- Endpoint: `/coins/bitcoin/market_chart`
- HTTP method: GET
- Quote currency: USD
- Requested historical range: 7 days
- HTTP status: 200 OK

### Response structure

The response contains three separate arrays:

- prices
- market_caps
- total_volumes

Each observation is a two-element array:

- Unix timestamp in milliseconds
- Measurement value

### Observed characteristics

- 169 observations in each array.
- All three arrays contain identical timestamp sequences.
- Timestamps are unique and sorted in ascending order.
- 167 intervals are exactly one hour.
- The final interval is shorter than one hour.
- The first and last observations span approximately seven days.
- Historical timestamps must be converted from milliseconds
  into UTC timestamps during processing.

### Preliminary data-model decisions

- Combine the three arrays into one historical fact dataset.
- Match observations using timestamps.
- Validate timestamp alignment before combining arrays.
- Preserve the source timestamp.
- Include coin ID and quote currency in the logical record key.
- Account for overlapping observations during repeated backfills.
- Do not assume every interval will be exactly one hour.

### Source limitations

- Historical granularity is controlled by the API plan.
- The seven-day request returned hourly observations,
  with a final partial interval.
- Further profiling is needed to understand long-range
  historical availability and data revisions.
