import hashlib
import json
from datetime import datetime

import duckdb

from collect_once import PROJECT_ROOT
from inspect_snapshot import load_latest


SQL = """
WITH expanded AS (
    SELECT
        CAST(collected_at AS TIMESTAMPTZ) AS collected_at,
        unnest(payload.data.stations) AS station
    FROM snapshot
),
eligible AS (
    SELECT *
    FROM expanded
    WHERE station.is_installed = 1
      AND station.is_renting = 1
      AND station.last_reported > 0
      AND (
          epoch(collected_at) - station.last_reported
      ) BETWEEN 0 AND 900
      AND station.num_bikes_available >= 0
)
SELECT
    COUNT(*) AS eligible_stations,
    COUNT(*) FILTER (
        WHERE station.num_bikes_available = 0
    ) AS empty_stations
FROM eligible
"""


def main():
    # Select the file once; both calculations use this exact snapshot.
    path, snapshot = load_latest("station_status")
    rows = snapshot["payload"]["data"]["stations"]

    station_ids = [row.get("station_id") for row in rows]
    if (
        any(not value for value in station_ids)
        or len(station_ids) != len(set(station_ids))
    ):
        raise ValueError("Missing or duplicate station IDs")

    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        connection.read_json(str(path)).create_view("snapshot")
        sql_result = connection.execute(SQL).fetchone()

    observed_at = datetime.fromisoformat(
        snapshot["collected_at"]
    ).timestamp()

    eligible = []
    for row in rows:
        reported = row.get("last_reported")
        bikes = row.get("num_bikes_available")

        if (
            not isinstance(reported, (int, float))
            or isinstance(reported, bool)
            or reported <= 0
            or not isinstance(bikes, (int, float))
            or isinstance(bikes, bool)
            or bikes < 0
        ):
            continue

        if (
            row.get("is_installed") == 1
            and row.get("is_renting") == 1
            and 0 <= observed_at - reported <= 900
        ):
            eligible.append(row)

    python_result = (
        len(eligible),
        sum(row["num_bikes_available"] == 0 for row in eligible),
    )

    passed = sql_result == python_result
    denominator, numerator = sql_result
    share = numerator / denominator if denominator else None

    report = {
        "snapshot_file": path.name,
        "snapshot_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "collected_at": snapshot["collected_at"],
        "freshness_threshold_seconds": 900,
        "metric_definition": (
            "Zero available bikes among installed, rental-enabled "
            "stations with valid nonnegative bike counts and "
            "last_reported within 15 minutes of collection. "
            "No capacity filter."
        ),
        "duckdb": {
            "eligible_stations": denominator,
            "empty_stations": numerator,
            "empty_share": share,
        },
        "python": {
            "eligible_stations": python_result[0],
            "empty_stations": python_result[1],
        },
        "passed": passed,
        "sql": SQL,
    }

    evidence = PROJECT_ROOT / "artifacts" / "divvy" / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    report_path = evidence / f"sql_check_{path.stem}.json"
    report_path.write_text(
        json.dumps(report, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )

    print(f"Snapshot: {path.name}")
    print(f"SQL:    eligible={sql_result[0]}, empty={sql_result[1]}")
    print(f"Python: eligible={python_result[0]}, empty={python_result[1]}")
    print(
        f"Zero-bike share: {share:.2%}"
        if share is not None else "Zero-bike share: N/A"
    )
    print(f"Evidence: {report_path.relative_to(PROJECT_ROOT)}")

    if not passed:
        raise AssertionError("FAIL: SQL and Python results differ")
    print("PASS: SQL and Python agree")


if __name__ == "__main__":
    main()