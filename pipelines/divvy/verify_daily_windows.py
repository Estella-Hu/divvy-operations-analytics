import csv
import io
import json
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path
from zipfile import ZipFile

import duckdb


ROOT = Path(__file__).resolve().parents[2]
HISTORY = ROOT / "artifacts/divvy/history"
EVIDENCE = ROOT / "artifacts/divvy/evidence"

SQL = """
WITH daily AS (
    SELECT
        CAST(start_date AS DATE) AS day,
        CAST(trip_count AS BIGINT) AS trip_count
    FROM read_parquet(?)
    WHERE start_date >= DATE '2025-12-01'
      AND start_date < DATE '2026-01-01'
),
windowed AS (
    SELECT
        day,
        trip_count,
        RANK() OVER (ORDER BY trip_count DESC) AS volume_rank,
        LAG(trip_count) OVER (ORDER BY day) AS previous_day_trips,
        COUNT(*) OVER (
            ORDER BY day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS window_days,
        AVG(trip_count) OVER (
            ORDER BY day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS partial_average
    FROM daily
)
SELECT
    day,
    trip_count,
    volume_rank,
    previous_day_trips,
    100.0 * (trip_count - previous_day_trips)
        / NULLIF(previous_day_trips, 0) AS day_over_day_pct,
    CASE WHEN window_days = 7 THEN partial_average END
        AS moving_average_7d
FROM windowed
ORDER BY day
"""


def main():
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    expected_dates = [
        date(2025, 12, 1) + timedelta(days=index)
        for index in range(31)
    ]

    # Independent baseline: read original CSV without using Spark output.
    counts = Counter()
    invalid_timestamps = 0
    source = HISTORY / "downloads/202512-divvy-tripdata.zip"

    with ZipFile(source) as archive:
        members = [
            name for name in archive.namelist()
            if name.lower().endswith(".csv")
            and not name.startswith("__MACOSX/")
        ]
        if len(members) != 1:
            raise ValueError("Expected exactly one source CSV")

        with archive.open(members[0]) as raw:
            reader = csv.DictReader(
                io.TextIOWrapper(raw, encoding="utf-8-sig")
            )
            for row in reader:
                try:
                    started = datetime.fromisoformat(row["started_at"].strip())
                    ended = datetime.fromisoformat(row["ended_at"].strip())
                except (ValueError, TypeError):
                    invalid_timestamps += 1
                    continue

                if (
                    datetime(2025, 12, 1) <= started < datetime(2026, 1, 1)
                    and ended > started
                ):
                    counts[started.date()] += 1

    daily_path = str(HISTORY / "processed/202512_v1/daily/**/*.parquet")

    with duckdb.connect() as connection:
        cursor = connection.execute(SQL, [daily_path])
        columns = [item[0] for item in cursor.description]
        actual = [dict(zip(columns, row)) for row in cursor.fetchall()]

    # ROWS-based windows represent calendar days only if no dates are missing.
    actual_dates = [row["day"] for row in actual]
    if actual_dates != expected_dates:
        raise ValueError(
            "Daily output must contain exactly one row for every December day; "
            "calendar-window assumptions do not hold."
        )

    mismatches = []
    for index, row in enumerate(actual):
        day = expected_dates[index]
        current = counts[day]
        previous = counts[expected_dates[index - 1]] if index else None
        rank = 1 + sum(counts[other] > current for other in expected_dates)

        expected = {
            "trip_count": current,
            "volume_rank": rank,
            "previous_day_trips": previous,
            "day_over_day_pct": (
                100 * (current - previous) / previous
                if previous else None
            ),
            "moving_average_7d": (
                sum(counts[d] for d in expected_dates[index - 6:index + 1]) / 7
                if index >= 6 else None
            ),
        }

        for field, value in expected.items():
            observed = row[field]
            if value is None or observed is None:
                matches = value is None and observed is None
            elif field in ("day_over_day_pct", "moving_average_7d"):
                matches = abs(float(observed) - value) <= 1e-8
            else:
                matches = observed == value

            if not matches:
                mismatches.append({
                    "day": day.isoformat(),
                    "field": field,
                    "sql": observed,
                    "python": value,
                })

    csv_path = EVIDENCE / "daily_windows.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(actual)

    report = {
        "sql_input": "Spark daily Parquet output",
        "independent_input": "Original trip CSV inside downloaded ZIP",
        "scope": "Positive-duration trips starting in December 2025",
        "timestamp_assumption": "Source timestamps are local wall-clock times",
        "calendar_complete": actual_dates == expected_dates,
        "days_checked": len(actual),
        "fields_checked_per_day": 5,
        "raw_trip_count": sum(counts.values()),
        "invalid_timestamp_rows": invalid_timestamps,
        "mismatches": mismatches,
        "passed": not mismatches and invalid_timestamps == 0,
        "definitions": {
            "rank": "Descending trip count; ties share rank with gaps",
            "day_over_day_pct": "100 * (today - previous day) / previous day",
            "moving_average_7d": "Current day plus six previous calendar days",
            "incomplete_windows": "NULL, not a shorter-window average",
        },
    }

    report_path = EVIDENCE / "daily_windows_verification.json"
    report_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    print(json.dumps(report, ensure_ascii=False, indent=2))
    print("\nFirst 8 days:")
    for row in actual[:8]:
        print(row)
    print(f"\nResults: {csv_path}")
    print(f"Verification: {report_path}")

    if not report["passed"]:
        raise SystemExit("FAIL: daily-window results differ")
    print("PASS: all 31 days and five fields match independent Python results")


if __name__ == "__main__":
    main()