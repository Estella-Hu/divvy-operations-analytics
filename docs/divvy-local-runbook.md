# Divvy Local Analysis Runbook

Run commands from the repository root.

This guide covers local historical analysis and file-based streaming.
Application/database setup and cloud execution require separate configuration.

## 1. Environment

Prerequisites: mise, Python 3.12, uv, and Java 17.

Create a separate pipeline environment in a fresh checkout:

```bash
mise install
mise exec -- uv venv --python 3.12 .venv-pipeline
mise exec -- uv pip install \
  --python .venv-pipeline/bin/python \
  -r pipelines/divvy/requirements-lock.txt
```

The application uses `.venv`; the pipeline uses `.venv-pipeline`.

## 2. Historical input

Place the original archive at:

```text
artifacts/divvy/history/downloads/202512-divvy-tripdata.zip
```

The archive used for the recorded results has SHA-256:

```text
bd171dbffa690aec3024b3605b86ec5120706eebc9d9bff69358130c58faed9a
```

Inspect its checksum, CSV headers, and sample rows:

```bash
.venv-pipeline/bin/python pipelines/divvy/inspect_history.py
```

Do not assume a replacement file produces the same recorded results.

## 3. Station information prerequisite

The historical profiler compares historical station identifiers with
a station-information snapshot.

In a fresh checkout, collect a snapshot:

```bash
.venv-pipeline/bin/python pipelines/divvy/collect_once.py
```

This writes station information and station status under:

```text
artifacts/divvy/raw/
```

A newly collected snapshot may differ from the original evidence.
Historical-to-current station matching results can therefore change.

## 4. Historical transformations

Run in this order:

```bash
mise exec -- .venv-pipeline/bin/python pipelines/divvy/profile_history.py
mise exec -- .venv-pipeline/bin/python pipelines/divvy/build_history.py
mise exec -- .venv-pipeline/bin/python pipelines/divvy/aggregate_stations.py
```

The profiler extracts the historical CSV.
The build creates ride-level and daily Parquet tables.
The station aggregation creates a station-activity table.

Outputs are under:

```text
artifacts/divvy/history/processed/202512_v1/
```

The build and station aggregation overwrite their corresponding
generated Parquet outputs. Preserve prior evidence before rerunning.

## 5. Independent checks and figures

```bash
.venv-pipeline/bin/python pipelines/divvy/verify_daily_windows.py
.venv-pipeline/bin/python pipelines/divvy/plot_daily_windows.py
.venv-pipeline/bin/python pipelines/divvy/plot_history_eda.py
.venv-pipeline/bin/python pipelines/divvy/benchmark_file_formats.py
```

Expected properties for the recorded historical input:

- 140,534 rows in the complete CSV.
- 140,522 positive-duration trips starting in December 2025.
- 31 daily rows.
- Five checked fields per day agree with independent Python results.
- CSV and Parquet contents and timed-query results agree.

Timing results vary by machine and system load. The recorded
37.91 ms and 25.19 ms medians are observations, not acceptance thresholds.

Generated reports and figures are written under:

```text
artifacts/divvy/evidence/
artifacts/divvy/figures/
```

## 6. File-based streaming

Use separate terminals in a fresh checkout or a deliberately
managed collection workspace.

Start Spark Structured Streaming:

```bash
mise exec -- .venv-pipeline/bin/python pipelines/divvy/stream_status.py
```

In another terminal, start the collector:

```bash
.venv-pipeline/bin/python pipelines/divvy/collect_live.py \
  --minutes 60 --interval 60
```

The collector writes timestamped JSON snapshots. Spark processes
arriving station-status files and writes Parquet with a checkpoint.

After collection finishes, allow Spark to process the remaining files.
Stop the streaming process with Ctrl+C, then run:

```bash
mise exec -- .venv-pipeline/bin/python pipelines/divvy/verify_stream.py
mise exec -- .venv-pipeline/bin/python pipelines/divvy/analyze_observation_window.py
.venv-pipeline/bin/python pipelines/divvy/plot_observation_window.py
```

A fresh collection produces new observations; it should not be
expected to reproduce the original 60 snapshots or 5.64% pooled share.

The checkpoint and streaming output belong together.
Do not delete one independently or mix a new experiment into the
original evidence directory without planning how to separate the runs.

## 7. Snapshot SQL validation

```bash
.venv-pipeline/bin/python pipelines/divvy/analyze_snapshot.py
```

This selects one station-status snapshot and compares DuckDB SQL
with an independent Python calculation using that same snapshot.

The command prints the path of its `sql_check_*.json` report.
Preserve that report and its corresponding raw snapshot for the
MongoDB comparison.

## 8. Evidence handling

The `artifacts/` directory is ignored by Git.
Generated reports and figures are not included merely by committing scripts.

Preserve a curated copy for submission. Keep credentials,
environment files, and connection strings out of submitted materials.

See `divvy-project.md` for findings, architecture, and evidence paths.

## Reproducibility status

These stages were executed during project development.
A complete fresh-checkout reproduction has not yet been verified.

Data-source acquisition instructions, database/application setup,
and the cloud runbook still need to accompany this guide.