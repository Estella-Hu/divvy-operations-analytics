import json

from pyspark.sql import SparkSession, functions as F

from collect_once import PROJECT_ROOT


def main():
    history_root = PROJECT_ROOT / "artifacts" / "divvy" / "history"
    csv_path = history_root / "extracted" / "202512-divvy-tripdata.csv"
    output_root = history_root / "processed" / "202512_v1"
    evidence_dir = PROJECT_ROOT / "artifacts" / "divvy" / "evidence"

    if not csv_path.exists():
        raise FileNotFoundError("Run profile_history.py first.")

    spark = (
        SparkSession.builder
        .appName("divvy-build-history")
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
            .withColumn("start_date", F.to_date("start_time"))
            .withColumn(
                "is_valid_time",
                F.coalesce(
                    F.col("start_time").isNotNull()
                    & F.col("end_time").isNotNull()
                    & (F.col("duration_seconds") > 0),
                    F.lit(False),
                ),
            )
            .withColumn(
                "is_start_in_december",
                F.coalesce(
                    (F.col("start_time")
                     >= F.lit("2025-12-01").cast("timestamp"))
                    & (F.col("start_time")
                       < F.lit("2026-01-01").cast("timestamp")),
                    F.lit(False),
                ),
            )
            .withColumn(
                "is_duration_over_24h",
                F.coalesce(
                    F.col("duration_seconds") > 86400,
                    F.lit(False),
                ),
            )
            .withColumn(
                "has_start_station",
                F.col("start_station_id").isNotNull(),
            )
            .withColumn(
                "has_end_station",
                F.col("end_station_id").isNotNull(),
            )
            .cache()
        )

        input_count = rides.count()

        missing_ids = rides.filter(F.col("ride_id").isNull()).count()
        duplicate_ids = (
            rides.groupBy("ride_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        if missing_ids or duplicate_ids:
            raise ValueError(
                f"Review ride IDs before writing: "
                f"missing={missing_ids}, duplicate_groups={duplicate_ids}"
            )

        december = rides.filter(
            F.col("is_valid_time") & F.col("is_start_in_december")
        )

        december_count = december.count()

        daily = (
            december.groupBy("start_date")
            .agg(
                F.count("*").alias("trip_count"),
                F.sum(
                    F.col("has_start_station").cast("long")
                ).alias("trips_with_start_station"),
                F.sum(
                    F.col("has_end_station").cast("long")
                ).alias("trips_with_end_station"),
                F.sum(
                    F.col("is_duration_over_24h").cast("long")
                ).alias("trips_over_24h"),
                F.avg("duration_seconds").alias(
                    "avg_duration_seconds_all"
                ),
                F.avg(
                    F.when(
                        ~F.col("is_duration_over_24h"),
                        F.col("duration_seconds"),
                    )
                ).alias("avg_duration_seconds_at_most_24h"),
            )
        )

        # Overwrite only this script's generated output tables.
        rides.write.mode("overwrite").parquet(
            str(output_root / "rides")
        )
        daily.write.mode("overwrite").parquet(
            str(output_root / "daily")
        )

        saved_rides = spark.read.parquet(str(output_root / "rides"))
        saved_daily = spark.read.parquet(str(output_root / "daily"))

        saved_count = saved_rides.count()
        daily_total = (
            saved_daily.agg(F.sum("trip_count").alias("total"))
            .first()["total"]
            or 0
        )

        passed = (
            saved_count == input_count
            and daily_total == december_count
        )

        report = {
            "source_file": csv_path.name,
            "time_assumption": (
                "Timezone-free timestamps interpreted as America/Chicago; "
                "source convention still to be confirmed."
            ),
            "monthly_metric_definition": (
                "Trips with positive duration and valid timestamps "
                "starting in December 2025, within this source file. "
                "Missing station IDs and durations over 24 hours "
                "do not exclude trips from the monthly count."
            ),
            "input_rows": input_count,
            "saved_detail_rows": saved_count,
            "december_valid_start_trips": december_count,
            "sum_of_daily_trip_counts": daily_total,
            "missing_ride_ids": missing_ids,
            "duplicate_ride_id_groups": duplicate_ids,
            "passed": passed,
        }

        evidence_dir.mkdir(parents=True, exist_ok=True)
        report_path = evidence_dir / "history_build_202512.json"
        report_path.write_text(
            json.dumps(report, indent=2) + "\n",
            encoding="utf-8",
        )

        print("\nBuild verification:")
        print(json.dumps(report, indent=2))

        print("\nDaily trip counts:")
        (
            saved_daily.select(
                "start_date",
                "trip_count",
                "trips_with_start_station",
                "trips_with_end_station",
                "trips_over_24h",
            )
            .orderBy("start_date")
            .show(31, truncate=False)
        )

        print(f"\nOutput: {output_root.relative_to(PROJECT_ROOT)}")
        print(f"Evidence: {report_path.relative_to(PROJECT_ROOT)}")

        if not passed:
            raise RuntimeError("History build verification failed.")

        print("PASS: Detail count and daily totals reconcile.")

    finally:
        if rides is not None:
            rides.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()