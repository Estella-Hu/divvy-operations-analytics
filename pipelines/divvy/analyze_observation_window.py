import csv
import json
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote, urlparse

from pyspark.sql import SparkSession, functions as F

from collect_once import OUTPUT_ROOT, PROJECT_ROOT


def source_name(value):
    return Path(unquote(urlparse(value).path)).name


def raw_counts(path):
    envelope = json.loads(path.read_text(encoding="utf-8"))
    collected = datetime.fromisoformat(
        envelope["collected_at"].replace("Z", "+00:00")
    )
    if collected.tzinfo is None:
        raise ValueError(f"Missing timezone: {path.name}")

    stations = envelope["payload"]["data"]["stations"]
    ids = [station.get("station_id") for station in stations]
    if any(not value for value in ids) or len(set(ids)) != len(ids):
        raise ValueError(f"Missing or duplicate station IDs: {path.name}")

    eligible = 0
    empty = 0

    for station in stations:
        reported = station.get("last_reported")
        bikes = station.get("num_bikes_available")

        if not isinstance(reported, (int, float)):
            continue
        if not isinstance(bikes, (int, float)):
            continue

        age = collected.timestamp() - reported
        included = (
            station.get("is_installed") == 1
            and station.get("is_renting") == 1
            and reported > 0
            and 0 <= age <= 900
            and bikes >= 0
        )
        if included:
            eligible += 1
            empty += int(bikes == 0)

    return {
        "observations": len(stations),
        "eligible_stations": eligible,
        "empty_stations": empty,
    }


def main():
    processed = (
        PROJECT_ROOT / "artifacts/divvy/processed/station_observations_v1"
    )
    evidence = PROJECT_ROOT / "artifacts/divvy/evidence"
    evidence.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("divvy-observation-window-analysis")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        observations = spark.read.parquet(str(processed))

        duplicate_groups = (
            observations.groupBy("source_file", "station_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        age = (
            F.col("collected_at").cast("double")
            - F.col("last_reported")
        )
        eligible = F.coalesce(
            (F.col("is_installed") == 1)
            & (F.col("is_renting") == 1)
            & (F.col("last_reported") > 0)
            & age.between(0, 900)
            & (F.col("num_bikes_available") >= 0),
            F.lit(False),
        )

        grouped = (
            observations
            .groupBy("source_file", "collected_at")
            .agg(
                F.count("*").alias("observations"),
                F.sum(
                    F.when(eligible, 1).otherwise(0)
                ).alias("eligible_stations"),
                F.sum(
                    F.when(
                        eligible & (F.col("num_bikes_available") == 0),
                        1,
                    ).otherwise(0)
                ).alias("empty_stations"),
            )
            .withColumn(
                "collected_at_utc",
                F.date_format(
                    "collected_at", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"
                ),
            )
            .orderBy("collected_at", "source_file")
            .collect()
        )

        if not grouped:
            raise ValueError("No processed observations found")

        rows = []
        mismatches = []
        seen = set()

        for record in grouped:
            name = source_name(record["source_file"])
            if name in seen:
                raise ValueError(f"Multiple groups for snapshot: {name}")
            seen.add(name)

            expected = raw_counts(OUTPUT_ROOT / "station_status" / name)
            actual = {
                key: int(record[key])
                for key in expected
            }

            if actual != expected:
                mismatches.append({
                    "source_file": name,
                    "processed": actual,
                    "raw": expected,
                })

            denominator = actual["eligible_stations"]
            rows.append({
                "source_file": name,
                "collected_at_utc": record["collected_at_utc"],
                **actual,
                "empty_share_pct": (
                    round(100 * actual["empty_stations"] / denominator, 4)
                    if denominator else None
                ),
            })

        raw_files = {
            path.name
            for path in (OUTPUT_ROOT / "station_status").glob("*.json")
        }
        missing_from_processed = sorted(raw_files - seen)

        csv_path = evidence / "observation_window_summary.csv"
        with csv_path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)

        total_eligible = sum(row["eligible_stations"] for row in rows)
        total_empty = sum(row["empty_stations"] for row in rows)
        comparable = [
            row for row in rows if row["empty_share_pct"] is not None
        ]

        passed = (
            duplicate_groups == 0
            and not mismatches
            and not missing_from_processed
        )

        report = {
            "definition": (
                "Installed, renting, report age 0–900 seconds at collection, "
                "and nonnegative available-bike count; empty means zero bikes"
            ),
            "freshness_threshold_seconds": 900,
            "snapshot_count": len(rows),
            "first_collection_utc": rows[0]["collected_at_utc"],
            "last_collection_utc": rows[-1]["collected_at_utc"],
            "total_observations": sum(row["observations"] for row in rows),
            "eligible_station_observations": total_eligible,
            "empty_station_observations": total_empty,
            "pooled_empty_share_pct": (
                round(100 * total_empty / total_eligible, 4)
                if total_eligible else None
            ),
            "lowest_snapshot_empty_share": (
                min(comparable, key=lambda row: row["empty_share_pct"])
                if comparable else None
            ),
            "highest_snapshot_empty_share": (
                max(comparable, key=lambda row: row["empty_share_pct"])
                if comparable else None
            ),
            "duplicate_station_snapshot_groups": duplicate_groups,
            "missing_from_processed": missing_from_processed,
            "raw_vs_processed_mismatches": mismatches,
            "passed": passed,
            "limitations": [
                "Collected-window observations, not current availability.",
                "Repeated station observations are not unique stations.",
                "Pooled share is not a time-weighted empty-duration estimate.",
                "Eligible station membership may change between snapshots.",
                "A 15-minute freshness threshold is an analytical choice.",
                "Execution uses local[2], not a multi-machine cluster.",
            ],
        }

        report_path = evidence / "observation_window_verification.json"
        report_path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

        print(json.dumps(report, ensure_ascii=False, indent=2))
        print(f"\nCSV: {csv_path}")
        print(f"Report: {report_path}")

        if not passed:
            raise SystemExit("FAIL: inspect the verification report")
        print("PASS: every snapshot matches independent raw-JSON counts")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()