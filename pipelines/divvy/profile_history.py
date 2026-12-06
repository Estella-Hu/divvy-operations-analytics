import json
import shutil
from zipfile import ZipFile

from pyspark.sql import SparkSession, functions as F

from collect_once import PROJECT_ROOT
from inspect_snapshot import load_latest


def count_when(condition, name):
    return F.count(F.when(condition, 1)).alias(name)


def main():
    history_root = PROJECT_ROOT / "artifacts" / "divvy" / "history"
    archive_path = history_root / "downloads" / "202512-divvy-tripdata.zip"
    extracted_dir = history_root / "extracted"
    csv_name = "202512-divvy-tripdata.csv"
    csv_path = extracted_dir / csv_name

    extracted_dir.mkdir(parents=True, exist_ok=True)

    with ZipFile(archive_path) as archive:
        with archive.open(csv_name) as source:
            with csv_path.open("wb") as destination:
                shutil.copyfileobj(source, destination)

    info_path, information = load_latest("station_information")
    current_station_codes = {
        row["short_name"].strip()
        for row in information["payload"]["data"]["stations"]
        if isinstance(row.get("short_name"), str)
        and row["short_name"].strip()
    }

    spark = (
        SparkSession.builder
        .appName("divvy-history-profile")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "America/Chicago")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    rides = None

    try:
        raw = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("mode", "FAILFAST")
            .csv(str(csv_path))
        )

        normalized = raw.select(
            [
                F.when(F.trim(F.col(name)) == "", None)
                .otherwise(F.trim(F.col(name)))
                .alias(name)
                for name in raw.columns
            ]
        )

        rides = (
            normalized
            .withColumn("start_time", F.try_to_timestamp("started_at"))
            .withColumn("end_time", F.try_to_timestamp("ended_at"))
            .withColumn(
                "duration_seconds",
                F.col("end_time").cast("double")
                - F.col("start_time").cast("double"),
            )
            .cache()
        )

        outside_december = (
            (F.col("start_time") < F.lit("2025-12-01").cast("timestamp"))
            | (F.col("start_time") >= F.lit("2026-01-01").cast("timestamp"))
        )

        summary = (
            rides.agg(
                F.count("*").alias("total_rows"),
                F.countDistinct("ride_id").alias(
                    "distinct_nonnull_ride_ids"
                ),
                count_when(
                    F.col("ride_id").isNull(),
                    "missing_ride_id",
                ),
                count_when(
                    F.col("start_station_id").isNull(),
                    "missing_start_station",
                ),
                count_when(
                    F.col("end_station_id").isNull(),
                    "missing_end_station",
                ),
                count_when(
                    F.col("start_time").isNull()
                    | F.col("end_time").isNull(),
                    "missing_or_unparseable_time",
                ),
                count_when(
                    F.col("duration_seconds") <= 0,
                    "nonpositive_duration",
                ),
                count_when(
                    F.col("duration_seconds") > 86400,
                    "duration_over_24h",
                ),
                count_when(
                    outside_december,
                    "start_outside_december",
                ),
            )
            .first()
            .asDict()
        )

        summary["extra_rows_for_repeated_ride_ids"] = (
            summary["total_rows"]
            - summary["missing_ride_id"]
            - summary["distinct_nonnull_ride_ids"]
        )

        percentiles = (
            rides.filter(F.col("duration_seconds") > 0)
            .approxQuantile(
                "duration_seconds",
                [0.50, 0.95, 0.99],
                0.001,
            )
        )

        code_table = spark.createDataFrame(
            [(code,) for code in sorted(current_station_codes)],
            "code string",
        )

        matching = {}

        for side in ("start", "end"):
            column_name = f"{side}_station_id"
            present = rides.filter(F.col(column_name).isNotNull())
            present_count = present.count()

            matched_count = (
                present.join(
                    F.broadcast(code_table),
                    present[column_name] == code_table["code"],
                    "left_semi",
                )
                .count()
            )

            matching[side] = {
                "rows_with_station_code": present_count,
                "rows_matching_current_short_name": matched_count,
                "match_share_among_nonmissing": (
                    matched_count / present_count
                    if present_count
                    else None
                ),
            }

        outside_rows = (
            rides.filter(outside_december)
            .select(
                "ride_id",
                "started_at",
                "ended_at",
                "duration_seconds",
            )
            .orderBy("start_time")
        )

        longest_rows = (
            rides.select(
                "ride_id",
                "started_at",
                "ended_at",
                "duration_seconds",
                "rideable_type",
            )
            .orderBy(
                F.desc("duration_seconds"),
                F.asc("ride_id"),
            )
            .limit(10)
        )

        report = {
            "archive": archive_path.name,
            "station_information_file": info_path.name,
            "time_assumption": (
                "Timezone-free trip timestamps interpreted as "
                "America/Chicago; source convention still to be confirmed."
            ),
            "quality_counts": summary,
            "positive_duration_percentiles_seconds": dict(
                zip(("p50", "p95", "p99"), percentiles)
            ),
            "station_code_matching": matching,
            "rideable_type_counts": [
                row.asDict()
                for row in (
                    rides.groupBy("rideable_type")
                    .count()
                    .orderBy("rideable_type")
                    .collect()
                )
            ],
            "member_type_counts": [
                row.asDict()
                for row in (
                    rides.groupBy("member_casual")
                    .count()
                    .orderBy("member_casual")
                    .collect()
                )
            ],
            "outside_december_examples": [
                row.asDict()
                for row in outside_rows.limit(20).collect()
            ],
            "ten_longest_trips": [
                row.asDict()
                for row in longest_rows.collect()
            ],
        }

        evidence_dir = PROJECT_ROOT / "artifacts" / "divvy" / "evidence"
        evidence_dir.mkdir(parents=True, exist_ok=True)
        report_path = evidence_dir / "history_profile_202512.json"

        report_path.write_text(
            json.dumps(report, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )

        print("\nQuality counts:")
        print(json.dumps(summary, indent=2))

        print("\nPositive duration percentiles in seconds:")
        print(
            json.dumps(
                report["positive_duration_percentiles_seconds"],
                indent=2,
            )
        )

        print("\nStation code matching:")
        print(json.dumps(matching, indent=2))

        print("\nRideable type counts:")
        print(json.dumps(report["rideable_type_counts"], indent=2))

        print("\nMember type counts:")
        print(json.dumps(report["member_type_counts"], indent=2))

        print("\nTrips starting outside December 2025 (up to 20):")
        outside_rows.show(20, truncate=False)

        print("\nTen longest trips:")
        longest_rows.show(10, truncate=False)

        print(f"\nSaved: {report_path.relative_to(PROJECT_ROOT)}")

    finally:
        if rides is not None:
            rides.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()