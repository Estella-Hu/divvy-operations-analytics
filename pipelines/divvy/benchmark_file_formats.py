import csv
import hashlib
import io
import json
import platform
import shutil
import statistics
import time
from pathlib import Path
from zipfile import ZipFile

import duckdb


ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "artifacts/divvy/history/downloads/202512-divvy-tripdata.zip"
WORK = ROOT / "artifacts/divvy/benchmark"
EVIDENCE = ROOT / "artifacts/divvy/evidence"

QUERY = """
WITH parsed AS (
    SELECT
        TRY_CAST(started_at AS TIMESTAMP) AS started,
        TRY_CAST(ended_at AS TIMESTAMP) AS ended
    FROM source_data
),
valid AS (
    SELECT
        CAST(started AS DATE) AS day,
        date_diff('microsecond', started, ended) AS duration_us
    FROM parsed
    WHERE started >= TIMESTAMP '2025-12-01'
      AND started < TIMESTAMP '2026-01-01'
      AND ended > started
)
SELECT
    day,
    COUNT(*) AS trip_count,
    SUM(duration_us) AS total_duration_us,
    SUM(CASE WHEN duration_us > 86400000000 THEN 1 ELSE 0 END)
        AS trips_over_24h
FROM valid
GROUP BY day
ORDER BY day
"""


def sql_literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def main():
    WORK.mkdir(parents=True, exist_ok=True)
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    csv_path = WORK / "trips.csv"
    parquet_path = WORK / "trips.parquet"

    with ZipFile(SOURCE) as archive:
        members = [
            name for name in archive.namelist()
            if name.lower().endswith(".csv")
            and not name.startswith("__MACOSX/")
        ]
        if len(members) != 1:
            raise ValueError("Expected exactly one CSV")
        with archive.open(members[0]) as src, csv_path.open("wb") as dst:
            shutil.copyfileobj(src, dst)

    # Explicitly preserve the original columns as text in both formats.
    with csv_path.open(encoding="utf-8-sig", newline="") as handle:
        headers = next(csv.reader(handle))
    schema = "{" + ", ".join(
        f"{sql_literal(name)}: 'VARCHAR'" for name in headers
    ) + "}"

    csv_reader = (
        f"read_csv({sql_literal(csv_path)}, header=true, "
        f"auto_detect=false, delim=',', quote='\"', escape='\"', "
        f"columns={schema})"
    )
    parquet_reader = f"read_parquet({sql_literal(parquet_path)})"

    with duckdb.connect() as connection:
        connection.execute("SET threads=2")
        began = time.perf_counter()
        connection.execute(
            f"COPY (SELECT * FROM {csv_reader}) "
            f"TO {sql_literal(parquet_path)} "
            "(FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        conversion_seconds = time.perf_counter() - began

        # Compare every row, including duplicate multiplicities.
        difference_count = connection.execute(f"""
            SELECT COUNT(*) FROM (
                (SELECT * FROM {csv_reader}
                 EXCEPT ALL SELECT * FROM {parquet_reader})
                UNION ALL
                (SELECT * FROM {parquet_reader}
                 EXCEPT ALL SELECT * FROM {csv_reader})
            ) differences
        """).fetchone()[0]
        if difference_count:
            raise ValueError("CSV and Parquet contents differ")

        raw_rows = connection.execute(
            f"SELECT COUNT(*) FROM {csv_reader}"
        ).fetchone()[0]

    readers = {"csv": csv_reader, "parquet": parquet_reader}

    def run_query(kind):
        # Connection and view setup are outside the timer.
        with duckdb.connect() as connection:
            connection.execute("SET threads=2")
            connection.execute(
                f"CREATE VIEW source_data AS SELECT * FROM {readers[kind]}"
            )
            began = time.perf_counter()
            result = connection.execute(QUERY).fetchall()
            elapsed = time.perf_counter() - began
        return result, elapsed

    baseline, _ = run_query("csv")
    other, _ = run_query("parquet")
    if baseline != other:
        raise ValueError("Warm-up query results differ")
    if len(baseline) != 31 or sum(row[1] for row in baseline) != 140522:
        raise ValueError("Unexpected daily results")

    trials = []
    for trial in range(1, 8):
        order = ["csv", "parquet"] if trial % 2 else ["parquet", "csv"]
        for position, kind in enumerate(order, start=1):
            result, elapsed = run_query(kind)
            if result != baseline:
                raise ValueError(f"Result mismatch: trial {trial}, {kind}")
            trials.append({
                "trial": trial,
                "position": position,
                "format": kind,
                "seconds": elapsed,
            })

    medians = {
        kind: statistics.median(
            row["seconds"] for row in trials if row["format"] == kind
        )
        for kind in readers
    }

    report = {
        "duckdb_version": duckdb.__version__,
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "threads": 2,
        "raw_rows": raw_rows,
        "csv_sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest(),
        "csv_bytes": csv_path.stat().st_size,
        "parquet_bytes": parquet_path.stat().st_size,
        "parquet_compression": "ZSTD",
        "column_types": "All VARCHAR in both formats",
        "conversion_seconds": conversion_seconds,
        "row_content_differences": difference_count,
        "query_results_equal": True,
        "measured_runs_per_format": 7,
        "median_seconds": medians,
        "csv_median_divided_by_parquet_median": (
            medians["csv"] / medians["parquet"]
        ),
        "trials": trials,
        "limitations": [
            "Single-machine, small-data file-format experiment.",
            "OS file cache was not cleared; these are warmed-file measurements.",
            "Query timing includes execute and fetch, excludes connection/view setup.",
            "Conversion and full-content validation are outside query timing.",
            "Does not measure distributed scale-out or cold-storage performance.",
        ],
    }

    (EVIDENCE / "file_format_benchmark.json").write_text(
        json.dumps(report, indent=2), encoding="utf-8"
    )
    (EVIDENCE / "file_format_benchmark.sql").write_text(
        "-- source_data is bound to CSV or Parquet by the benchmark script.\n"
        + QUERY,
        encoding="utf-8",
    )
    with (EVIDENCE / "file_format_benchmark_trials.csv").open(
        "w", newline="", encoding="utf-8"
    ) as handle:
        writer = csv.DictWriter(handle, fieldnames=list(trials[0]))
        writer.writeheader()
        writer.writerows(trials)

    print(json.dumps(
        {key: value for key, value in report.items() if key != "trials"},
        indent=2,
    ))
    print("PASS: full contents and all timed query results match")


if __name__ == "__main__":
    main()