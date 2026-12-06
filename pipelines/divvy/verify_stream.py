import json
from urllib.parse import unquote, urlparse

from pyspark.sql import SparkSession, functions as F

from collect_once import OUTPUT_ROOT, PROJECT_ROOT


def main():
    output = (
        PROJECT_ROOT / "artifacts" / "divvy"
        / "processed" / "station_observations_v1"
    )

    spark = (
        SparkSession.builder
        .appName("divvy-stream-verification")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    observations = None

    try:
        # Read the output root so Spark uses the streaming commit log.
        observations = spark.read.parquet(str(output)).cache()
        total = observations.count()

        per_file = (
            observations.groupBy("source_file")
            .count()
            .collect()
        )

        expected_total = 0
        mismatches = []

        for row in per_file:
            filename = unquote(
                urlparse(row["source_file"]).path
            ).rsplit("/", 1)[-1]

            raw_path = OUTPUT_ROOT / "station_status" / filename
            raw = json.loads(raw_path.read_text(encoding="utf-8"))
            expected = len(raw["payload"]["data"]["stations"])
            expected_total += expected

            if row["count"] != expected:
                mismatches.append({
                    "file": filename,
                    "expected": expected,
                    "actual": row["count"],
                })

        duplicate_groups = (
            observations
            .groupBy("source_file", "station_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        missing_ids = observations.filter(
            F.col("station_id").isNull()
            | (F.trim(F.col("station_id")) == "")
        ).count()

        print(f"\nProcessed snapshot files: {len(per_file):,}")
        print(f"Expected station rows: {expected_total:,}")
        print(f"Actual station rows:   {total:,}")
        print(f"Files with count mismatch: {len(mismatches)}")
        print(f"Duplicate file/station groups: {duplicate_groups}")
        print(f"Missing station IDs: {missing_ids}")

        print("\nFreshness flags across all processed observations:")
        observations.groupBy("is_fresh_15m").count().show()

        print("Latest observations:")
        (
            observations.select(
                "collected_at",
                "station_id",
                "num_bikes_available",
                "station_age_seconds",
                "is_fresh_15m",
            )
            .orderBy(
                F.col("collected_at").desc(),
                F.col("station_id"),
            )
            .show(5, truncate=False)
        )

        passed = (
            total > 0
            and total == expected_total
            and not mismatches
            and duplicate_groups == 0
            and missing_ids == 0
        )

        print("PASS" if passed else "FAIL")
        if not passed:
            raise RuntimeError(f"Verification failed: {mismatches[:5]}")

    finally:
        if observations is not None:
            observations.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()