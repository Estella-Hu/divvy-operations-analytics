# Divvy Operations Analytics

## Business problem

Divvy operations analysts need to understand historical station activity
and identify zero-bike observations during a monitored availability window.

This project combines historical trip analysis with live station-status
collection. It makes data coverage and freshness explicit so that analysts
can distinguish observed activity from missing or stale information.

Historical departures and arrivals describe trip events, not current
inventory. Their difference is not evidence of lost bikes or a direct
rebalancing requirement.

## Architecture

```mermaid
flowchart TD
    H[Historical trip CSV] --> B[Spark batch processing]
    B --> P[Historical Parquet tables]
    P --> D[DuckDB SQL and independent CSV validation]
    P --> DB[PostgreSQL historical summaries]
    DB --> A[AI SQL assistant and web interface]
    G[Live GBFS station feeds] --> R[Timestamped raw JSON]
    R --> S[Spark Structured Streaming to Parquet]
    R --> M[MongoDB snapshot aggregation]
```

The streaming outputs are analyzed separately for freshness and
zero-bike observations. MongoDB and DuckDB calculations are compared
using the same selected snapshot and eligibility rules.

The assistant currently queries historical PostgreSQL summaries.
Live availability is not connected to the assistant.

An additional Google Cloud Serverless for Apache Spark batch validates
historical counts and durations against an independent baseline.

## Tool responsibilities

| Tool | Role |
|---|---|
| Spark | Historical transformations and incremental processing of arriving station snapshots |
| Parquet | File-based analytical storage |
| DuckDB | SQL analysis, window queries, and local file-format measurements |
| MongoDB | Snapshot document storage and independent MQL aggregation |
| PostgreSQL | Historical summary tables used by the application |
| AI agent and web application | Natural-language access to historical SQL results |

The live collector polls GBFS and writes timestamped JSON files.
Spark Structured Streaming processes those files incrementally.
This is a file-based streaming pipeline, not a Kafka pipeline.

## Data and scope

### Historical trips

Input file: `202512-divvy-tripdata.zip`.

The supplied CSV contains 140,534 rows.
The primary daily analysis includes 140,522 positive-duration trips
starting in December 2025.

Source timestamps are interpreted as local wall-clock times.
The whole-file EDA and December-start analysis have different scopes.

### Station observations

The captured window contains 60 station-status snapshots and
125,100 station observations.

The window spans approximately 78 minutes and includes an early
collection gap. It should not be described as uninterrupted
one-minute sampling.

For the availability analysis, an eligible observation requires:

- An installed station accepting rentals.
- A positive last-reported timestamp.
- A reporting age between 0 and 900 seconds.
- A nonnegative available-bike count.

The 15-minute freshness threshold is an analytical choice.

Historical trips and live station observations come from different
periods. Current station information is not treated as a historical
inventory record.

## Validated findings

### Historical data quality

- Start-station IDs are missing in 26,926 rows, approximately 19.2%.
- End-station IDs are missing in 30,045 rows, approximately 21.4%.
- Missing start and end IDs can overlap; these percentages must not
  be added to estimate the fraction of affected trips.
- No invalid timestamps or nonpositive durations were found by the
  whole-file EDA script.
- Median duration is 7.32 minutes; P95 is 28.01 minutes and P99 is
  59.29 minutes.
- The full file contains 125 trips longer than 24 hours.

Station-level results therefore describe only records with the
required station identifiers.

### December-start analysis

- Positive-duration trips: 140,522.
- Average duration including long trips: 12.87 minutes.
- Trips lasting at most 24 hours: 140,400.
- Average duration for that subset: 11.58 minutes.

The 24-hour restriction is a sensitivity analysis, not a declaration
that longer trips are invalid.

All 31 daily results and five checked fields per day agree with an
independent Python calculation from the original CSV.

The trailing seven-day average includes the current day and six
preceding calendar days. The first six values are unavailable.

### Observed station availability

Across the captured window, 3,947 of 69,927 eligible station
observations had zero available bikes, approximately 5.64%.

This is a pooled observation share. It is neither the percentage of
unique stations that experienced a shortage nor a time-weighted
measure of shortage duration.

### File-format experiment

The local DuckDB experiment uses two threads and the same 140,534
rows, with all columns represented as VARCHAR in both formats.

| Measure | CSV | Parquet with ZSTD |
|---|---:|---:|
| File size, decimal MB | 28.30 | 4.62 |
| Median query time over seven runs | 37.91 ms | 25.19 ms |

Full row contents and all measured query results matched.
Parquet conversion took approximately 0.195 seconds, measured
separately from query execution.

The operating-system file cache was not cleared. These are local,
small-data, warmed-file measurements, not distributed scaling or
cold-storage benchmarks.

## Cloud validation

Batch `divvy-history-check-001` completed successfully using
runtime 2.2.91 and Spark 3.5.3.

All six reported comparisons against the independent historical
baseline passed. The reported analysis time was 17.99 seconds and
excluded resource provisioning.

This run demonstrates successful cloud execution and result
agreement. Partition counts alone do not prove that multiple
workers executed tasks, and this small validation is not a
scalability benchmark.

## Evidence index

The table below lists original generated paths relative to the
repository root. Curated copies are available in
[the submission evidence directory](../submission_evidence/divvy/).
Within that directory, `evidence/` contains reports and `figures/`
contains charts.

| Evidence | Path |
|---|---|
| Daily window results | `artifacts/divvy/evidence/daily_windows.csv` |
| Independent daily checks | `artifacts/divvy/evidence/daily_windows_verification.json` |
| Historical EDA summary | `artifacts/divvy/evidence/history_eda_summary.json` |
| File-format benchmark | `artifacts/divvy/evidence/file_format_benchmark.json` |
| Individual benchmark timings | `artifacts/divvy/evidence/file_format_benchmark_trials.csv` |
| Observation-window checks | `artifacts/divvy/evidence/observation_window_verification.json` |
| Cloud result report | `artifacts/divvy/evidence/cloud/history-check-001-report.json` |
| Cloud batch metadata | `artifacts/divvy/evidence/cloud/history-check-001-batch.json` |
| Daily trend chart | `artifacts/divvy/figures/daily_trips_moving_average.png` |
| Historical EDA chart | `artifacts/divvy/figures/history_eda.png` |
| Availability-window chart | `artifacts/divvy/figures/station_availability_window.png` |

Original generated artifacts remain under the ignored `artifacts/`
directory. The curated submission copy contains 21 files and a
SHA-256 manifest; it does not include the raw trip or station datasets.

## Project provenance

The application builds on the existing business-analysis agent
scaffold. Project-specific work includes Divvy ingestion,
transformations, validation, analytical queries, charts, cloud
verification, and adaptation of the application’s domain context.

## Remaining reproducibility documentation

Before submission, document the data download and usage terms,
environment setup, secret variable names without values,
pipeline execution order, cloud submission command, and demo steps.