import argparse
import json
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    # Let the cloud service configure the cluster; do not set local[2].
    spark = (
        SparkSession.builder
        .appName("divvy-cloud-history-verification")
        .config("spark.sql.session.timeZone", "America/Chicago")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    started = time.perf_counter()

    try:
        raw = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("mode", "FAILFAST")
            .csv(args.input)
        )

        parsed = (
            raw.select("started_at", "ended_at")
            .withColumn("start_ts", F.expr("try_cast(started_at AS timestamp)"))
            .withColumn("end_ts", F.expr("try_cast(ended_at AS timestamp)"))
            .withColumn(
                "duration_us",
                F.expr("unix_micros(end_ts) - unix_micros(start_ts)"),
            )
        )

        valid = (
            parsed.filter(
                (F.col("start_ts") >= F.lit("2025-12-01").cast("timestamp"))
                & (F.col("start_ts") < F.lit("2026-01-01").cast("timestamp"))
                & (F.col("duration_us") > 0)
            )
            .repartition(8)
        )
        short = F.col("duration_us") <= 86_400_000_000

        result = valid.agg(
            F.count("*").alias("trip_count_all"),
            F.sum("duration_us").alias("total_duration_us_all"),
            F.sum(F.when(short, 1).otherwise(0)).alias("trip_count_at_most_24h"),
            F.sum(F.when(short, F.col("duration_us"))).alias(
                "total_duration_us_at_most_24h"
            ),
            F.round(F.avg("duration_us") / 60_000_000, 2).alias(
                "average_minutes_all"
            ),
            F.round(
                F.avg(F.when(short, F.col("duration_us"))) / 60_000_000, 2
            ).alias("average_minutes_at_most_24h"),
        ).first().asDict()

        expected = {
            "trip_count_all": 140522,
            "total_duration_us_all": 108505003838000,
            "trip_count_at_most_24h": 140400,
            "total_duration_us_at_most_24h": 97531440869000,
            "average_minutes_all": 12.87,
            "average_minutes_at_most_24h": 11.58,
        }
        checks = {
            key: result[key] == expected_value
            for key, expected_value in expected.items()
        }

        report = {
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "input": args.input,
            "spark_version": spark.version,
            "spark_master": spark.sparkContext.master,
            "application_id": spark.sparkContext.applicationId,
            "default_parallelism": spark.sparkContext.defaultParallelism,
            "analysis_partitions": valid.rdd.getNumPartitions(),
            "analysis_elapsed_seconds": round(time.perf_counter() - started, 3),
            "actual": result,
            "expected_from_independent_raw_csv_check": expected,
            "checks": checks,
            "passed": all(checks.values()),
            "scope": "Positive-duration trips starting in December 2025",
            "limitations": [
                "Elapsed time excludes cloud resource provisioning.",
                "This small-data validation is not a scalability benchmark.",
                "Partition count alone does not prove multiple workers executed tasks.",
            ],
        }

        text = json.dumps(report, ensure_ascii=False, indent=2)
        print("DIVVY_VERIFICATION_REPORT\n" + text)

        # A new destination is required, so earlier evidence is not overwritten.
        spark.createDataFrame([(text,)], ["value"]).coalesce(1).write.mode(
            "errorifexists"
        ).text(args.output)

        if not report["passed"]:
            raise RuntimeError("Cloud results differ from independent baseline")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
