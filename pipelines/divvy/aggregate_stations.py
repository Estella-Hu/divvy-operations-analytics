import json

from pyspark.sql import SparkSession, functions as F

from collect_once import PROJECT_ROOT


def in_december(column_name):
    return (
        (F.col(column_name) >= F.lit("2025-12-01").cast("timestamp"))
        & (F.col(column_name) < F.lit("2026-01-01").cast("timestamp"))
    )


def main():
    root = (
        PROJECT_ROOT
        / "artifacts"
        / "divvy"
        / "history"
        / "processed"
        / "202512_v1"
    )
    evidence_dir = PROJECT_ROOT / "artifacts" / "divvy" / "evidence"

    spark = (
        SparkSession.builder
        .appName("divvy-station-activity")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "America/Chicago")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    activity = None

    try:
        rides = spark.read.parquet(str(root / "rides"))

        valid = rides.filter(F.col("is_valid_time"))

        departures = (
            valid.filter(
                in_december("start_time")
                & F.col("has_start_station")
            )
            .select(
                F.col("start_station_id").alias("station_code"),
                F.lit(1).cast("long").alias("departures"),
                F.lit(0).cast("long").alias("arrivals"),
            )
        )

        arrivals = (
            valid.filter(
                in_december("end_time")
                & F.col("has_end_station")
            )
            .select(
                F.col("end_station_id").alias("station_code"),
                F.lit(0).cast("long").alias("departures"),
                F.lit(1).cast("long").alias("arrivals"),
            )
        )

        expected_departures = departures.count()
        expected_arrivals = arrivals.count()

        activity = (
            departures.unionByName(arrivals)
            .groupBy("station_code")
            .agg(
                F.sum("departures").alias("departures"),
                F.sum("arrivals").alias("arrivals"),
            )
            .withColumn(
                "net_outflow",
                F.col("departures") - F.col("arrivals"),
            )
            .withColumn(
                "total_activity",
                F.col("departures") + F.col("arrivals"),
            )
            .cache()
        )

        # Keep historical names as reference labels, without choosing
        # an arbitrary name when one station code has multiple names.
        start_names = valid.select(
            F.col("start_station_id").alias("station_code"),
            F.col("start_station_name").alias("station_name"),
        )
        end_names = valid.select(
            F.col("end_station_id").alias("station_code"),
            F.col("end_station_name").alias("station_name"),
        )

        names = (
            start_names.unionByName(end_names)
            .filter(
                F.col("station_code").isNotNull()
                & F.col("station_name").isNotNull()
            )
            .groupBy("station_code")
            .agg(
                F.sort_array(
                    F.collect_set("station_name")
                ).alias("historical_names")
            )
        )

        result = (
            activity.join(names, "station_code", "left")
            .withColumn(
                "historical_names",
                F.concat_ws(" | ", F.col("historical_names")),
            )
        )

        output_path = root / "station_activity"
        result.write.mode("overwrite").parquet(str(output_path))

        saved = spark.read.parquet(str(output_path))

        totals = (
            saved.agg(
                F.count("*").alias("station_count"),
                F.sum("departures").alias("departures"),
                F.sum("arrivals").alias("arrivals"),
                F.sum("net_outflow").alias("net_outflow"),
            )
            .first()
            .asDict()
        )

        unique_codes = saved.select("station_code").distinct().count()

        passed = (
            totals["departures"] == expected_departures
            and totals["arrivals"] == expected_arrivals
            and totals["net_outflow"]
            == expected_departures - expected_arrivals
            and totals["station_count"] == unique_codes
        )

        report = {
            "source": "202512-divvy-tripdata.csv",
            "scope": (
                "Observed station activity within this source file. "
                "Departures use December start times; arrivals use "
                "December end times. Only positive-duration trips "
                "with valid timestamps are included."
            ),
            "time_assumption": "America/Chicago",
            "missing_station_policy": (
                "Exclude only the endpoint whose station code is missing."
            ),
            "interpretation": (
                "Net outflow is recorded departures minus arrivals, "
                "not measured inventory change or unmet demand."
            ),
            "expected_departures": expected_departures,
            "expected_arrivals": expected_arrivals,
            "saved_totals": totals,
            "passed": passed,
        }

        evidence_dir.mkdir(parents=True, exist_ok=True)
        report_path = evidence_dir / "station_activity_202512.json"
        report_path.write_text(
            json.dumps(report, indent=2) + "\n",
            encoding="utf-8",
        )

        print("\nStation aggregation verification:")
        print(json.dumps(report, indent=2))

        columns = [
            "station_code",
            "departures",
            "arrivals",
            "net_outflow",
            "historical_names",
        ]

        print("\nTop 10 stations by departures:")
        (
            saved.orderBy(F.desc("departures"), "station_code")
            .select(*columns)
            .show(10, truncate=45)
        )

        print("\nTop 10 stations by net outflow:")
        (
            saved.orderBy(F.desc("net_outflow"), "station_code")
            .select(*columns)
            .show(10, truncate=45)
        )

        print("\nTop 10 stations by net inflow:")
        (
            saved.orderBy(F.asc("net_outflow"), "station_code")
            .select(*columns)
            .show(10, truncate=45)
        )

        if not passed:
            raise RuntimeError("Station aggregation verification failed.")

        print(f"\nSaved: {output_path.relative_to(PROJECT_ROOT)}")
        print("PASS: Station totals reconcile with eligible endpoints.")

    finally:
        if activity is not None:
            activity.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()