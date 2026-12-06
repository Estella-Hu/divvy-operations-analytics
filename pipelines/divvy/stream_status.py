import json
import time

from pyspark.sql import SparkSession, functions as F

from collect_once import OUTPUT_ROOT, PROJECT_ROOT


# Declare types explicitly so every batch uses the same schema.
INPUT_SCHEMA = """
    source_url STRING,
    collected_at STRING,
    payload STRUCT<
        last_updated: BIGINT,
        data: STRUCT<
            stations: ARRAY<STRUCT<
                station_id: STRING,
                num_bikes_available: BIGINT,
                num_bikes_disabled: BIGINT,
                num_docks_available: BIGINT,
                num_docks_disabled: BIGINT,
                is_installed: BIGINT,
                is_renting: BIGINT,
                is_returning: BIGINT,
                last_reported: BIGINT
            >>
        >
    >
"""


def main():
    output = (
        PROJECT_ROOT / "artifacts" / "divvy"
        / "processed" / "station_observations_v1"
    )
    checkpoint = (
        PROJECT_ROOT / "artifacts" / "divvy"
        / "checkpoints" / "station_observations_v1"
    )
    evidence = PROJECT_ROOT / "artifacts" / "divvy" / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("divvy-station-stream")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    query = None

    try:
        raw = (
            spark.readStream
            .schema(INPUT_SCHEMA)
            .option("mode", "FAILFAST")
            .option("pathGlobFilter", "*.json")
            .option("maxFilesPerTrigger", 5)
            .json(str(OUTPUT_ROOT / "station_status"))
        )

        stations = raw.select(
            F.input_file_name().alias("source_file"),
            "source_url",
            F.to_timestamp("collected_at").alias("collected_at"),
            F.col("payload.last_updated").alias("feed_updated_epoch"),
            F.explode("payload.data.stations").alias("station"),
        )

        observations = (
            stations.select(
                "source_file",
                "source_url",
                "collected_at",
                "feed_updated_epoch",
                "station.*",
            )
            .withColumn(
                "station_age_seconds",
                F.col("collected_at").cast("double")
                - F.col("last_reported"),
            )
            .withColumn(
                "is_fresh_15m",
                F.coalesce(
                    (F.col("last_reported") > 0)
                    & F.col("station_age_seconds").between(0, 900),
                    F.lit(False),
                ),
            )
            .withColumn("observation_date", F.to_date("collected_at"))
        )

        query = (
            observations.writeStream
            .queryName("divvy_station_observations")
            .format("parquet")
            .outputMode("append")
            .partitionBy("observation_date")
            .option("path", str(output))
            .option("checkpointLocation", str(checkpoint))
            .trigger(processingTime="15 seconds")
            .start()
        )

        print(f"Output: {output}", flush=True)
        print("Streaming started. Press Control+C to stop.", flush=True)

        last_batch = None
        while query.isActive:
            progress = query.lastProgress

            if progress and progress["batchId"] != last_batch:
                last_batch = progress["batchId"]

                with (evidence / "stream_progress.jsonl").open(
                    "a", encoding="utf-8"
                ) as handle:
                    handle.write(json.dumps(progress) + "\n")

                print(
                    f"batch={last_batch} "
                    f"input_snapshot_rows={progress['numInputRows']} "
                    f"duration_ms="
                    f"{progress.get('durationMs', {}).get('triggerExecution')}",
                    flush=True,
                )

            time.sleep(2)

        if query.exception() is not None:
            raise RuntimeError(str(query.exception()))

    except KeyboardInterrupt:
        print("\nStopping stream...", flush=True)

    finally:
        if query is not None:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()