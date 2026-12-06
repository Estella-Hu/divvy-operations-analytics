# Divvy Operations Analytics

Historical trip analysis, live station-status processing, and an
AI-assisted SQL interface for exploring verified results.

## Business problem

Divvy operations analysts need to understand historical station
activity and identify zero-bike observations during a monitored
availability window.

Missing station identifiers, stale reports, and long-duration trips
can change the interpretation of results. This project makes those
limitations explicit and checks key numbers independently.

The intended outcome is better-supported investigation of station
activity and observed availability—not an automated rebalancing plan.

## Architecture

```mermaid
flowchart TD
    H[Historical trip CSV] --> B[Spark batch processing]
    B --> P[Historical Parquet tables]
    P --> D[DuckDB SQL and independent validation]
    P --> DB[PostgreSQL summaries]
    DB --> A[AI SQL assistant and web interface]
    G[Live GBFS feeds] --> R[Timestamped JSON snapshots]
    R --> S[Spark Structured Streaming to Parquet]
    R --> M[MongoDB snapshot verification]
```

The web assistant queries historical summaries.
Streaming availability analysis and MongoDB verification are
separate pipeline components.

A Google Cloud Serverless for Apache Spark batch additionally
checks historical results against an independent baseline.

## Figures and evidence

### Historical trip trends

![Daily trips and seven-day moving average](submission_evidence/divvy/figures/daily_trips_moving_average.png)

### Data quality and trip durations

![Historical data quality and duration profile](submission_evidence/divvy/figures/history_eda.png)

### Observed station availability

![Station availability during the collection window](submission_evidence/divvy/figures/station_availability_window.png)

The [evidence index](submission_evidence/divvy/evidence/README.md)
contains aggregate results, verification reports, benchmark timings,
and cloud batch metadata.

The [manifest](submission_evidence/divvy/manifest.json) records the
size and SHA-256 checksum of each of the 21 evidence files.
Checksums support file-integrity verification; analytical correctness
is supported separately by the verification reports.

## Main results

| Analysis | Recorded result |
|---|---|
| Complete historical CSV | 140,534 rows |
| Positive-duration trips starting in December 2025 | 140,522 |
| Average duration for December-start trips | 12.87 minutes |
| Average duration restricted to trips lasting at most 24 hours | 11.58 minutes |
| Daily query validation | All 31 days and five checked fields per day matched |
| Live station-status collection | 60 snapshots; 125,100 station observations |
| Zero-bike share among eligible observations | 3,947 / 69,927, approximately 5.64% |
| Cloud verification | Batch succeeded; all six reported comparisons passed |
| Local CSV versus Parquet query medians | 37.91 ms versus 25.19 ms |

These results have different scopes. See the
[project report](docs/divvy-project.md) for definitions and limitations.

## Data sources

- Historical archive: `202512-divvy-tripdata.zip`, obtained through
  the [Divvy data portal](https://divvybikes.com/system-data).
- Live station information and status:
  [GBFS discovery feed](https://gbfs.divvybikes.com/gbfs/2.3/gbfs.json).
- Data use is subject to the
  [Divvy Data License Agreement](https://divvybikes.com/data-license-agreement).

Raw data is not bundled in this repository.
The acquisition path and recorded archive checksum are documented
in the guides below.

## How to run

Prerequisites include mise, Python 3.12, uv, and Java 17.
The web application also requires Node.js and pnpm, configured
through `mise.toml`.
For the optional cloud validation, see the [cloud runbook](docs/divvy-cloud-runbook.md).

Follow these guides in order:

1. [Data sources and service configuration](docs/divvy-data-and-services.md):
   obtain the archive and configure services when needed.
2. [Local pipeline runbook](docs/divvy-local-runbook.md):
   create the pipeline environment, transform historical data,
   validate queries, generate figures, and run streaming.
3. Return to the service guide to publish historical summaries
   to PostgreSQL and start the application.

Once application dependencies, credentials, and historical tables
are ready:

```bash
mise run dev
```

Open `http://localhost:3000`.

Historical file analysis does not require MongoDB, PostgreSQL,
or an AI API key. The historical profiler does require a
station-information snapshot, as described in the local runbook.

Cloud validation is an additional experiment and is not required
to start the local application.

## Demo questions

- How many positive-duration trips started in December 2025?
- Which five stations had the most departures?
- How does average duration change when excluding trips over 24 hours?
- Can these historical tables tell me which stations have bikes now?

The last question should produce an explanation of the data
limitation, rather than an invented current-availability answer.

## Verification approach

- Compare analytical results with calculations from the original CSV.
- Compare SQL and MongoDB aggregation on the same station snapshot.
- Validate all daily window-query results against independent Python.
- Verify PostgreSQL rows against their Parquet source.
- Check full CSV/Parquet content equality before timing equivalent queries.
- Retain cloud batch metadata and its result-verification report.

See the [evidence index](docs/divvy-project.md#evidence-index)
for generated report and figure paths.

## Scope and limitations

The historical sample fits on a laptop.
The streaming component processes newly arriving GBFS snapshot files
with Spark Structured Streaming.

Local Spark execution uses a single machine. Successful cloud
execution demonstrates cloud compatibility and result agreement;
it does not establish distributed speedup.

The file-format experiment uses small data and warmed files.
Its timings are not cold-storage or scale-out measurements.

Zero-bike percentages describe eligible observations within the
collection window, not unique stations or time-weighted shortage duration.

Historical departure/arrival differences are trip-event counts,
not measurements of inventory loss.

## Repository guide

| Location | Purpose |
|---|---|
| `pipelines/divvy/` | Collection, transformation, verification, and plotting scripts |
| `docs/divvy-project.md` | Architecture, findings, and evidence index |
| `docs/divvy-local-runbook.md` | Local pipeline execution order |
| `docs/divvy-data-and-services.md` | Data acquisition and service configuration |
| `data/` | Application domain context and prompts |
| `agent_app/` | Application backend and agent implementation |
| `artifacts/divvy/` | Locally generated data, reports, and figures; ignored by Git |

## Project provenance

The application builds on an existing business-analysis agent
scaffold. Divvy-specific work includes ingestion, batch and streaming
processing, analytical queries, independent validation, figures,
cloud verification, and application domain adaptation.

## Reproduction and submission status

A fresh clone was used to verify application dependency installation,
222 Python tests under Python 3.12.13, content consistency checks,
and the Next.js production build.

Full end-to-end reproduction of data acquisition, pipeline execution,
database publication, and cloud validation from a fresh checkout
has not yet been verified.

A curated evidence bundle is included under
`submission_evidence/divvy/`. Original generated outputs remain
under the ignored `artifacts/` directory.

The presentation, recording, and final submission ZIP remain to
be prepared.

Never include environment files, API keys, passwords, or connection
strings in the repository or submission materials.
